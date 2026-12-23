using System.Buffers.Binary;
using System.Globalization;

namespace Kuestenlogik.Surgewave.Core.Storage;

// What a log that is a replica of others knows about them: whose records it holds, and how it drops those that the
// leader does not have (KIP-101).
public sealed partial class PartitionLog
{
    private const string TruncationDirectoryName = ".truncated";
    private const string HighWatermarkFileName = "high-watermark";
    private const int TruncationReadBytes = 4 * 1024 * 1024;
    private const int NotReplicated = -1;
    private const int Following = -2;

    // The epoch this broker leads the partition in, or one of the two above.
    private int _leaderEpoch = NotReplicated;

    // Where the log ended when this broker took over as its leader.
    private long _tookOverAt;

    private readonly Lock _highWatermarkFile = new();
    private long _savedHighWatermark = -1;

    // How far the replicas were when this log was last open, until it is held again.
    private long? _knownHighWatermark;

    // Whoever leads has the records the others go by: an answer that was still on its way when it took over drops none.
    private bool Leads => _leaderEpoch >= 0;

    /// <inheritdoc/>
    public int LastLeaderEpoch => _epochs.Latest;

    /// <inheritdoc/>
    public EpochEnd? EndOfLeaderEpoch(int epoch) => _epochs.EndOf(epoch, NextOffset);

    /// <inheritdoc/>
    public void Lead(int leaderEpoch)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(leaderEpoch);
        _logDirectory?.ThrowIfOffline(_topicPartition);

        // No append is between the offset it takes and the epoch it is given.
        _appendLock.EnterWriteLock();
        try
        {
            _epochs.Begin(leaderEpoch, _nextOffset);
            if (_leaderEpoch != leaderEpoch)
                _tookOverAt = _nextOffset;
            _leaderEpoch = leaderEpoch;
        }
        catch (Exception ex) when (_logDirectory is not null && LogDirectory.IsStorageFailure(ex))
        {
            throw _logDirectory.Fail("note the leader of", _topicPartition, ex);
        }
        finally
        {
            _appendLock.ExitWriteLock();
        }
    }

    /// <inheritdoc/>
    public void Follow()
    {
        _appendLock.EnterWriteLock();
        try
        {
            _leaderEpoch = Following;
        }
        finally
        {
            _appendLock.ExitWriteLock();
        }
    }

    /// <summary>Truncates the log to <paramref name="offset"/>, as <see cref="DropFrom"/> does.</summary>
    public void TruncateTo(long offset) => DropFrom(offset);

    /// <inheritdoc/>
    public long DropFrom(long offset)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        return Truncating(() => offset < _nextOffset && !Leads ? CutSegmentsAt(offset) : _nextOffset);
    }

    /// <inheritdoc/>
    public long RestartAt(long offset)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        return Truncating(() =>
        {
            if (Leads)
                return _nextOffset;

            var end = CutSegmentsAt(_segments[0].BaseOffset);
            if (_segments is not [{ Size: 0 } empty] || !TryDelete(empty))
                return end;

            StartSegmentAt(offset);
            LogStartOffset = offset;
            SaveLogStartOffset();
            _knownHighWatermark = null;
            ForgetProducers(offset);
            return offset;
        });
    }

    /// <inheritdoc/>
    public Task<bool> WaitForAppendAsync(long offset, TimeSpan timeout, CancellationToken cancellationToken = default)
        => _progress.WaitForWrittenAsync(offset, timeout, cancellationToken);

    /// <inheritdoc/>
    public bool IsHighWatermarkKnown => !_progress.IsHeld || !Leads || HighWatermark >= _tookOverAt;

    /// <inheritdoc/>
    public void HoldHighWatermark()
    {
        if (_progress.IsHeld)
            return;

        _progress.Hold(_knownHighWatermark);
        _knownHighWatermark = null;
        SaveHighWatermark();
    }

    /// <inheritdoc/>
    public void AdvanceHighWatermark(long offset) => _progress.Replicated(offset);

    /// <inheritdoc/>
    public void ReleaseHighWatermark()
    {
        _knownHighWatermark = null;
        _progress.Release();
    }

    /// <summary>
    /// Keeps the high watermark for the next start, which would otherwise take the end of the log for it. A value that is
    /// behind is right still, so it is enough to do this now and then, and when the log is closed.
    /// </summary>
    internal void SaveHighWatermark()
    {
        if (!_segmentFactory.IsPersistent || !_progress.IsHeld || HighWatermark is var highWatermark && highWatermark == _savedHighWatermark)
            return;

        try
        {
            var path = Path.Combine(_baseDirectory, HighWatermarkFileName);
            lock (_highWatermarkFile)
            {
                File.WriteAllText(path + ".tmp", highWatermark.ToString(CultureInfo.InvariantCulture));
                File.Move(path + ".tmp", path, overwrite: true);
                _savedHighWatermark = highWatermark;
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // The older value stays, or none: the topic was deleted meanwhile, or the disk fails, which the next append tells.
        }
    }

    // Null for a log that was never held, which is one without replicas, or of a version before this one.
    private long? LoadHighWatermark()
    {
        var path = Path.Combine(_baseDirectory, HighWatermarkFileName);
        return _segmentFactory.IsPersistent && File.Exists(path)
            && long.TryParse(File.ReadAllText(path), NumberStyles.None, CultureInfo.InvariantCulture, out var saved)
                ? Math.Min(saved, _nextOffset)
                : null;
    }

    // The epoch lies outside of what the checksum of the batch covers.
    private void StampLeaderEpoch(Span<byte> batch)
    {
        if (Leads)
            BinaryPrimitives.WriteInt32BigEndian(batch[KafkaConstants.RecordBatch.PartitionLeaderEpochOffset..], _leaderEpoch);
    }

    // The batch of another log: of the leader's epoch it says it is, unless this log leads itself and mirrors a topic of
    // another cluster, whose epochs are not this one's.
    private void NoteLeaderEpoch(Span<byte> batch, long baseOffset)
    {
        StampLeaderEpoch(batch);
        if (_leaderEpoch == Following)
            _epochs.Begin(BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.PartitionLeaderEpochOffset..]), baseOffset);
    }

    private long Truncating(Func<long> cut)
    {
        _logDirectory?.ThrowIfOffline(_topicPartition);
        _appendLock.EnterWriteLock();
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _segmentWriteLock.Wait();
            try
            {
                lock (_segmentLock)
                {
                    _pendingDeletions.RetryPending();
                    var end = cut();
                    Volatile.Write(ref _nextOffset, end);
                    _progress.EndsAt(end);
                    Volatile.Write(ref _dirtyBytes, Math.Min(_dirtyBytes, TotalSize));
                    if (LogStartOffset > end)
                    {
                        LogStartOffset = end;
                        SaveLogStartOffset();
                    }

                    _epochs.CutAt(end);
                    CutProducersAt(end);
                    return end;
                }
            }
            finally
            {
                _segmentWriteLock.Release();
            }
        }
        catch (Exception ex) when (_logDirectory is not null && LogDirectory.IsStorageFailure(ex))
        {
            throw _logDirectory.Fail("truncate", _topicPartition, ex);
        }
        finally
        {
            _appendLock.ExitWriteLock();
        }
    }

    // From the end on, so a broker that stops in between is left with a shorter log and never with one that has a hole.
    // Returns the end of the log, which is behind the offset where a reader still has a file open (Windows).
    private long CutSegmentsAt(long offset)
    {
        while (_segments.Count > 0 && _segments[^1].BaseOffset >= offset)
        {
            var end = _segments[^1].CurrentOffset;
            if (!TryDelete(_segments[^1]))
                return end;
        }

        if (_segments.Count == 0)
            StartSegmentAt(offset);
        else if (_segments[^1].CurrentOffset > offset)
            ShortenLastSegment(offset);

        _activeSegment = _segments[^1];
        return _activeSegment.CurrentOffset;
    }

    private void StartSegmentAt(long offset)
    {
        _activeSegment = _segmentFactory.CreateSegment(_baseDirectory, offset, createNew: true, _maxSegmentBytes);
        _segments.Add(_activeSegment);
    }

    private bool TryDelete(ILogSegment segment)
    {
        var index = _segments.IndexOf(segment);
        _reader.RemoveMmapReader(segment.BaseOffset);
        segment.Dispose();
        try
        {
            segment.DeleteFiles();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException && _segmentFactory.IsPersistent)
        {
            _segments[index] = _segmentFactory.CreateSegment(_baseDirectory, segment.BaseOffset, createNew: false, _maxSegmentBytes);
            _activeSegment = _segments[^1];
            return false;
        }

        _createdBeforeCompaction.Remove(segment.BaseOffset);
        _segments.RemoveAt(index);
        return true;
    }

    private void ShortenLastSegment(long offset)
    {
        var segment = _segments[^1];
        var created = CreationTimeOf(segment);
        if (segment is IFileLogSegment { LogFilePath.Length: > 0 } file && File.Exists(file.LogFilePath))
        {
            var directory = Path.Combine(_baseDirectory, TruncationDirectoryName);
            DiscardUnfinished(directory);
            WriteAnew(directory, segment.BaseOffset, BatchesBefore(segment, offset)).Dispose();
            _reader.RemoveMmapReader(segment.BaseOffset);
            segment.Dispose();
            TryMoveInto(file.LogFilePath, directory);
            DiscardUnfinished(directory);
            _segments[^1] = _segmentFactory.CreateSegment(_baseDirectory, segment.BaseOffset, createNew: false, _maxSegmentBytes);
        }
        else
        {
            // An engine whose storage goes by the offset the segment begins at: there is room for one of them only.
            var kept = BatchesBefore(segment, offset).ToList();
            _reader.RemoveMmapReader(segment.BaseOffset);
            segment.Dispose();
            segment.DeleteFiles();
            _segments[^1] = WriteAnew(_baseDirectory, segment.BaseOffset, kept);
        }

        _createdBeforeCompaction[segment.BaseOffset] = created;
    }

    private ILogSegment WriteAnew(string directory, long baseOffset, IEnumerable<byte[]> batches)
    {
        var segment = _segmentFactory.CreateSegment(directory, baseOffset, createNew: true, _maxSegmentBytes);
        try
        {
            foreach (var batch in batches)
                segment.AppendBatchAsync(batch).AsTask().GetAwaiter().GetResult();
            segment.FlushAsync().AsTask().GetAwaiter().GetResult();
            return segment;
        }
        catch
        {
            segment.Dispose();
            throw;
        }
    }

    // Whole batches: where leaders changed, one of them ended and the next began.
    private static IEnumerable<byte[]> BatchesBefore(ILogSegment segment, long offset)
    {
        var position = segment.GetFirstMessageOffset() ?? offset;
        while (position < offset)
        {
            var batches = segment.ReadBatchesAsync(position, TruncationReadBytes).AsTask().GetAwaiter().GetResult();
            if (batches.Count == 0)
                yield break;

            foreach (var batch in batches)
            {
                position = BinaryPrimitives.ReadInt64BigEndian(batch) + RecordBatchSpan.OffsetsOf(batch);
                if (position > offset)
                    yield break;
                yield return batch;
            }
        }
    }
}
