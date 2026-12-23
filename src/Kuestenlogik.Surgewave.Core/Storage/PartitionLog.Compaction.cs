using System.Globalization;

namespace Kuestenlogik.Surgewave.Core.Storage;

// What compaction does to a log that is open and being read: a closed segment is swapped for one with fewer records.
public sealed partial class PartitionLog
{
    private const string CompactionDirectoryName = ".compacted";
    private const string LogStartOffsetFileName = "log-start-offset";

    // A segment's age for time-based retention is that of its records, not that of the file compaction wrote them to.
    private readonly Dictionary<long, DateTime> _createdBeforeCompaction = [];

    /// <summary>
    /// The segments compaction may rewrite: those that are closed, on all in-sync replicas, and kept in a file of record
    /// batches. A record that is not replicated yet may be dropped again, and what it replaced must still be there then.
    /// </summary>
    internal List<ILogSegment> CompactableSegments()
    {
        lock (_segmentLock)
        {
            return [.. _segments
                .Where(segment => segment != _activeSegment)
                .TakeWhile(segment => segment.CurrentOffset <= HighWatermark)
                .TakeWhile(segment => segment is IFileLogSegment { LogFilePath.Length: > 0 } file && File.Exists(file.LogFilePath))];
        }
    }

    /// <summary>
    /// Puts a segment with <paramref name="batches"/> in the place of <paramref name="segment"/>. Reads go on: one that
    /// is under way when the segment is closed starts over in the new one.
    /// </summary>
    /// <param name="segment">A closed segment.</param>
    /// <param name="batches">The batches to keep, at the offsets they have.</param>
    /// <param name="sizeRead">The size of the segment the batches were taken from.</param>
    /// <param name="cancellationToken">Cancels writing the new segment.</param>
    /// <returns>
    /// The bytes saved, or null where the segment stays: retention removed it meanwhile, a write that was under way when
    /// it was closed reached it, or, on Windows, a reader still has its file mapped. The next run tries again.
    /// </returns>
    internal async Task<long?> ReplaceSegmentAsync(
        ILogSegment segment, IAsyncEnumerable<byte[]> batches, long sizeRead, CancellationToken cancellationToken)
    {
        var directory = Path.Combine(_baseDirectory, CompactionDirectoryName);
        DiscardUnfinishedCompaction();
        try
        {
            using (var compacted = _segmentFactory.CreateSegment(directory, segment.BaseOffset, createNew: true, _maxSegmentBytes))
            {
                await foreach (var batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
                    await compacted.AppendBatchAsync(batch, cancellationToken).ConfigureAwait(false);
                await compacted.FlushAsync(cancellationToken).ConfigureAwait(false);
            }

            return Swap((IFileLogSegment)segment, directory, sizeRead);
        }
        finally
        {
            DiscardUnfinishedCompaction();
        }
    }

    private long? Swap(IFileLogSegment segment, string directory, long sizeRead)
    {
        _appendLock.EnterWriteLock();
        try
        {
            _segmentWriteLock.Wait();
            try
            {
                lock (_segmentLock)
                {
                    var index = _segments.IndexOf(segment);
                    if (_disposed || index < 0 || segment == _activeSegment || segment.Size != sizeRead)
                        return null;

                    // Where the log starts is not told by its first record any more.
                    if (index == 0)
                        SaveLogStartOffset();

                    _createdBeforeCompaction[segment.BaseOffset] = CreationTimeOf(segment);
                    _reader.RemoveMmapReader(segment.BaseOffset);
                    segment.Dispose();
                    var isMoved = TryMoveInto(segment.LogFilePath, directory);
                    _segments[index] = _segmentFactory.CreateSegment(
                        _baseDirectory, segment.BaseOffset, createNew: false, _maxSegmentBytes);
                    return isMoved ? sizeRead - _segments[index].Size : null;
                }
            }
            finally
            {
                _segmentWriteLock.Release();
            }
        }
        finally
        {
            _appendLock.ExitWriteLock();
        }
    }

    // The indexes go first and come last. They are rebuilt from the log where they are missing, so a broker that stops
    // anywhere in between opens either the old log or the new one, and never one with the other's index.
    private static bool TryMoveInto(string logFilePath, string directory)
    {
        var target = Path.GetDirectoryName(logFilePath)!;
        var logFileName = Path.GetFileName(logFilePath);
        try
        {
            foreach (var file in Directory.GetFiles(target, Path.GetFileNameWithoutExtension(logFilePath) + ".*"))
            {
                if (Path.GetFileName(file) != logFileName)
                    File.Delete(file);
            }

            File.Move(Path.Combine(directory, logFileName), logFilePath, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }

        foreach (var file in Directory.GetFiles(directory))
        {
            try
            {
                File.Move(file, Path.Combine(target, Path.GetFileName(file)), overwrite: true);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // An index: opening the segment writes it anew.
            }
        }

        return true;
    }

    private void DiscardUnfinishedCompaction() => DiscardUnfinished(Path.Combine(_baseDirectory, CompactionDirectoryName));

    private void DiscardUnfinished(string directory)
    {
        if (_segmentFactory.IsPersistent && Directory.Exists(directory))
            Directory.Delete(directory, recursive: true);
    }

    private DateTime CreationTimeOf(ILogSegment segment)
        => _createdBeforeCompaction.TryGetValue(segment.BaseOffset, out var created) ? created : segment.CreatedAt;

    // Compaction can take the last batches of a closed segment, or all of them: the offset is then read from the next one.
    private static bool HoldsNothingFrom(ILogSegment segment, long offset) => offset >= segment.CurrentOffset;

    // A compaction puts a new segment in the place of one after the other, so a read can meet several of them. It is
    // bounded only so that a segment that stays closed is an error and no endless loop.
    private const int MaxReadAttempts = 100;

    /// <summary>
    /// <paramref name="read"/>, again where compaction closed a segment under it.
    /// </summary>
    private async ValueTask<T> ReadAcrossCompactionAsync<T>(
        Func<PartitionLog, long, int, CancellationToken, ValueTask<T>> read, long startOffset, int maxBytes, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await read(this, startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
            }
            catch (ObjectDisposedException) when (!_disposed && attempt < MaxReadAttempts)
            {
                // The segment is replaced by now: the next read takes the new one.
            }
        }
    }

    // The offset the log starts at, for a log whose first record does not tell: compaction removed what was there, or
    // DeleteRecords moved the start into a segment.
    private void SaveLogStartOffset()
    {
        if (!_segmentFactory.IsPersistent)
            return;

        var path = Path.Combine(_baseDirectory, LogStartOffsetFileName);
        File.WriteAllText(path + ".tmp", LogStartOffset.ToString(CultureInfo.InvariantCulture));
        File.Move(path + ".tmp", path, overwrite: true);
    }

    // Null where it was not saved, or where the log has moved on since: retention removed the segment it was in.
    private long? LoadLogStartOffset()
    {
        var path = Path.Combine(_baseDirectory, LogStartOffsetFileName);
        return _segmentFactory.IsPersistent && File.Exists(path)
            && long.TryParse(File.ReadAllText(path), NumberStyles.None, CultureInfo.InvariantCulture, out var saved)
            && saved >= _segments[0].BaseOffset && saved <= _nextOffset
                ? saved
                : null;
    }
}
