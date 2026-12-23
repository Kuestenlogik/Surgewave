using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Core.Storage;

// What the log knows of its producers over a restart: from a file next to the segments, and from the batches behind it.
public sealed partial class PartitionLog
{
    private const string ProducersFileName = "producers";

    // Enough of a batch for its header and the key of a transaction marker.
    private const int HeadBytes = 128;

    // How many segments are read where nothing was saved. All of them could take a broker with much data hours.
    private const int SegmentsReadWithoutFile = 2;

    private static readonly TimeSpan LongestTransaction = TimeSpan.FromHours(1);

    private readonly Lock _producersFile = new();
    private long _producersSavedAt = -1;

    /// <inheritdoc/>
    public ProducerHistory Producers { get; } = new();

    private string ProducersPath => Path.Combine(_baseDirectory, ProducersFileName);

    private void RecoverProducers(long end)
    {
        if (_segmentFactory.IsPersistent && Producers.TryLoad(ProducersPath, end))
        {
            _producersSavedAt = Producers.End;
            NoteProducersFrom(Producers.End, writtenNow: true);
            return;
        }

        _producersSavedAt = -1;
        var first = _segmentFactory.IsPersistent ? Math.Max(0, _segments.Count - SegmentsReadWithoutFile) : 0;
        var from = Math.Max(_segments[first].BaseOffset, LogStartOffset);
        Producers.Clear(from);
        NoteProducersFrom(from, writtenNow: false);
        var now = DateTimeOffset.UtcNow;
        Producers.ForgetOpenBefore((now - LongestTransaction).ToUnixTimeMilliseconds(), now.ToUnixTimeMilliseconds());
    }

    // The file goes with the batches that are dropped: others will be at their offsets.
    private void CutProducersAt(long end)
    {
        Producers.CutAt(end);
        _producersSavedAt = -1;
        if (_segmentFactory.IsPersistent)
            File.Delete(ProducersPath);
        SaveProducers();
    }

    // The log goes on behind records it never had, among which are the ends of transactions.
    private void ForgetProducers(long end)
    {
        Producers.Clear(end);
        _producersSavedAt = -1;
        if (_segmentFactory.IsPersistent)
            File.Delete(ProducersPath);
    }

    private void NoteProducer(ReadOnlySpan<byte> batch, long baseOffset)
        => Producers.Note(batch, baseOffset, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), HighWatermark);

    // The records say when they were created, which may be long before they were written.
    private void NoteProducersFrom(long offset, bool writtenNow)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (var segment in _segments)
        {
            if (segment.CurrentOffset <= offset)
                continue;
            foreach (var head in HeadsOf(segment))
            {
                var baseOffset = BinaryPrimitives.ReadInt64BigEndian(head);
                if (baseOffset >= offset)
                {
                    var written = writtenNow ? now : BinaryPrimitives.ReadInt64BigEndian(head.AsSpan(KafkaConstants.RecordBatch.MaxTimestampOffset));
                    Producers.Note(head, baseOffset, written, HighWatermark);
                }
            }
        }
    }

    /// <summary>
    /// Saves what is known of the producers. The log is read from there on when it is opened, so this is done now and then,
    /// at the end of each segment and when the log is closed.
    /// </summary>
    internal void SaveProducers()
    {
        if (!_segmentFactory.IsPersistent || Producers.End is var end && end == _producersSavedAt || end <= LogStartOffset)
            return;

        lock (_producersFile)
        {
            try
            {
                Producers.Save(ProducersPath);
                _producersSavedAt = end;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // The older file stays, or none: more is read then.
            }
        }
    }

    // The beginning of each batch, without reading the records where the segment is a file of batches.
    private static IEnumerable<byte[]> HeadsOf(ILogSegment segment)
    {
        if (segment is not IFileLogSegment { LogFilePath: { Length: > 0 } path } || !File.Exists(path))
            return BatchesBefore(segment, segment.CurrentOffset);

        segment.FlushAsync().AsTask().GetAwaiter().GetResult();
        return HeadsIn(path, segment.Size);
    }

    private static IEnumerable<byte[]> HeadsIn(string path, long size)
    {
        using var file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var head = new byte[HeadBytes];
        for (long position = 0, length; position + KafkaConstants.RecordBatch.HeaderSize <= size; position += length)
        {
            var read = RandomAccess.Read(file, head, position);
            if (read < KafkaConstants.RecordBatch.HeaderSize || head[KafkaConstants.RecordBatch.MagicOffset] != KafkaConstants.Magic.V2)
                yield break;
            head.AsSpan(read).Clear();
            length = BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(KafkaConstants.RecordBatch.LengthOffset)) + (long)KafkaConstants.RecordBatch.PartitionLeaderEpochOffset;
            if (length < KafkaConstants.RecordBatch.HeaderSize)
                yield break;
            yield return head;
        }
    }
}
