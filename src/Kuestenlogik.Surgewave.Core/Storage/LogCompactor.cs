using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Log compactor - keeps only the latest value for each key in a partition.
/// Rewrites log segments to remove superseded records (older values for same key).
/// </summary>
/// <remarks>
/// A record that stays keeps its offset, its timestamp, its headers and its batch's codec: its bytes are copied, not
/// written anew. Of a transaction's records only committed ones supersede others; those of an aborted one go. Transaction
/// markers stay.
/// </remarks>
public sealed class LogCompactor
{
    private const int ReadChunkBytes = 16 * 1024 * 1024;

    private readonly CompactionConfig _config;

    /// <summary>Creates the compactor with the given settings.</summary>
    public LogCompactor(CompactionConfig? config = null)
    {
        _config = config ?? CompactionConfig.Default;
    }

    /// <summary>
    /// Compact a partition log by keeping only the latest value for each key
    /// </summary>
    /// <returns>Number of records removed during compaction</returns>
    public async Task<CompactionResult> CompactAsync(
        PartitionLog log,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(log);

        // The active segment is never compacted, and neither is one that is not kept in a file.
        var segments = log.CompactableSegments();
        var decisions = new Decisions(_config, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        foreach (var segment in segments)
        {
            await foreach (var batch in ReadAsync(segment, cancellationToken).ConfigureAwait(false))
                decisions.Learn(batch);
        }

        var recordsRemoved = 0L;
        var bytesRemoved = 0L;
        var segmentsCompacted = 0;

        // From the oldest on, and no further than the first that cannot be replaced: a tombstone must not go while a
        // value it deletes is still there.
        foreach (var segment in segments)
        {
            var size = segment.Size;
            var removed = 0L;
            await foreach (var batch in ReadAsync(segment, cancellationToken).ConfigureAwait(false))
                removed += decisions.CountRemoved(batch);
            if (removed == 0)
                continue;

            if (await log.ReplaceSegmentAsync(segment, KeptAsync(segment, decisions, cancellationToken), size, cancellationToken)
                    .ConfigureAwait(false) is not { } saved)
                break;

            recordsRemoved += removed;
            bytesRemoved += saved;
            segmentsCompacted++;
        }

        return new CompactionResult(recordsRemoved, bytesRemoved, segmentsCompacted);
    }

    private static async IAsyncEnumerable<byte[]> KeptAsync(
        ILogSegment segment, Decisions decisions, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var batch in ReadAsync(segment, cancellationToken).ConfigureAwait(false))
        {
            if (decisions.Compact(batch) is { } kept)
                yield return kept;
        }
    }

    // Every batch of a segment, a chunk at a time. A segment that was not read to its end is not compacted: what was
    // missed would be lost.
    private static async IAsyncEnumerable<byte[]> ReadAsync(
        ILogSegment segment, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var size = segment.Size;
        var next = segment.BaseOffset;
        var bytesRead = 0L;
        while (bytesRead < size)
        {
            var batches = await segment.ReadBatchesAsync(next, ReadChunkBytes, cancellationToken).ConfigureAwait(false);
            if (batches.Count == 0) // a batch that is larger than the chunk
                batches = await segment.ReadBatchesAsync(next, int.MaxValue, cancellationToken).ConfigureAwait(false);
            if (batches.Count == 0)
                break;

            foreach (var batch in batches)
            {
                bytesRead += batch.Length;
                next = RecordBatchValidator.GetBaseOffset(batch) + RecordBatchSpan.OffsetsOf(batch);
                yield return batch;
            }
        }

        if (bytesRead != size)
            throw new InvalidDataException(
                $"The segment at offset {segment.BaseOffset} has {size} bytes, of which {bytesRead} could be read as record batches");
    }

    /// <summary>
    /// Which records go: learned from every batch in the order of the log, then asked for each of them again.
    /// </summary>
    private sealed class Decisions(CompactionConfig config, long now)
    {
        private readonly Dictionary<byte[], long> _latest = new(SimdByteArrayComparer.Instance);
        private readonly Dictionary<long, OpenTransaction> _open = [];
        private readonly HashSet<long> _aborted = [];
        private long _firstUnreadable = long.MaxValue;

        public void Learn(byte[] batch)
        {
            var baseOffset = RecordBatchValidator.GetBaseOffset(batch);
            var producerId = TransactionalBatches.TransactionalProducerOf(batch);
            if (!TryRead(batch, out var records, out var section))
            {
                _firstUnreadable = Math.Min(_firstUnreadable, baseOffset);
                return;
            }

            if (IsControl(batch))
            {
                if (records.Count > 0
                    && TransactionalBatches.IsCommitMarker(records[0].Key(section)) is { } isCommit
                    && _open.Remove(producerId, out var ended))
                {
                    if (isCommit)
                        ended.Records.ForEach(record => Supersede(record.Key, record.Offset));
                    else
                        _aborted.UnionWith(ended.Batches);
                }

                return;
            }

            OpenTransaction? transaction = null;
            if (producerId >= 0)
            {
                if (!_open.TryGetValue(producerId, out transaction))
                    _open[producerId] = transaction = new OpenTransaction();
                transaction.Batches.Add(baseOffset);
            }

            var timestamps = RecordTimestamps.Of(batch);
            foreach (var record in records)
            {
                if (record.KeyLength < 0 || now - timestamps.At(record.TimestampDelta) < config.MinCompactionLagMs)
                    continue;
                var key = record.Key(section).ToArray();
                if (transaction is null)
                    Supersede(key, baseOffset + record.OffsetDelta);
                else
                    transaction.Records.Add((key, baseOffset + record.OffsetDelta));
            }
        }

        public int CountRemoved(byte[] batch)
            => TryRead(batch, out var records, out var section) ? records.Count - Kept(batch, records, section).Count : 0;

        /// <summary>The batch without the records that go; null where that is all of them.</summary>
        public byte[]? Compact(byte[] batch)
        {
            if (!TryRead(batch, out var records, out var section))
                return batch;
            var kept = Kept(batch, records, section);
            return kept.Count == records.Count ? batch : kept.Count == 0 ? null : Rebuild(batch, kept, section);
        }

        private void Supersede(byte[] key, long offset)
        {
            if (!_latest.TryGetValue(key, out var latest) || latest < offset)
                _latest[key] = offset;
        }

        private List<RecordAt> Kept(byte[] batch, List<RecordAt> records, ReadOnlySpan<byte> section)
        {
            if (IsControl(batch))
                return records;

            var baseOffset = RecordBatchValidator.GetBaseOffset(batch);
            if (_aborted.Contains(baseOffset))
                return [];

            // A value that may still be committed, or that could not be read, may be one that a later tombstone deletes.
            var tombstonesStayFrom = _open.Values.Select(open => open.Batches[0]).Append(_firstUnreadable).Min();
            var timestamps = RecordTimestamps.Of(batch);
            var kept = new List<RecordAt>(records.Count);
            foreach (var record in records)
            {
                var offset = baseOffset + record.OffsetDelta;
                if (record.KeyLength >= 0 && _latest.TryGetValue(record.Key(section).ToArray(), out var latest))
                {
                    var isExpiredTombstone = offset == latest && record.IsTombstone && offset < tombstonesStayFrom
                        && now - timestamps.At(record.TimestampDelta) >= config.DeleteRetentionMs;
                    if (offset < latest || isExpiredTombstone)
                        continue;
                }

                kept.Add(record);
            }

            return kept;
        }

        private sealed class OpenTransaction
        {
            public List<long> Batches { get; } = [];
            public List<(byte[] Key, long Offset)> Records { get; } = [];
        }
    }

    /// <summary>A record in the records section of its batch; the key length is -1 for a record without a key.</summary>
    private readonly record struct RecordAt(
        int Start, int Length, long TimestampDelta, int OffsetDelta, int KeyStart, int KeyLength, bool IsTombstone)
    {
        public ReadOnlySpan<byte> Key(ReadOnlySpan<byte> section) => section.Slice(KeyStart, Math.Max(KeyLength, 0));

        public ReadOnlySpan<byte> Bytes(ReadOnlySpan<byte> section) => section.Slice(Start, Length);
    }

    private static bool IsControl(ReadOnlySpan<byte> batch) =>
        (BinaryPrimitives.ReadInt16BigEndian(batch[KafkaConstants.RecordBatch.AttributesOffset..])
            & KafkaConstants.Attributes.IsControlBatchBit) != 0;

    // The kept records as they are, under a header that is right for them. The base offset, the base timestamp and the
    // attributes stay, as the records' deltas and codec do.
    private static byte[] Rebuild(byte[] batch, List<RecordAt> kept, ReadOnlySpan<byte> section)
    {
        var keptSection = new byte[kept.Sum(record => record.Length)];
        var position = 0;
        foreach (var record in kept)
        {
            record.Bytes(section).CopyTo(keptSection.AsSpan(position));
            position += record.Length;
        }

        var records = CompressionCodec.Compress(keptSection, CompressionCodec.GetCompressionTypeFromBatch(batch));
        var rebuilt = new byte[KafkaConstants.RecordBatch.HeaderSize + records.Length];
        batch.AsSpan(0, KafkaConstants.RecordBatch.HeaderSize).CopyTo(rebuilt);
        records.CopyTo(rebuilt, KafkaConstants.RecordBatch.HeaderSize);

        var timestamps = RecordTimestamps.Of(batch);
        BinaryPrimitives.WriteInt32BigEndian(
            rebuilt.AsSpan(KafkaConstants.RecordBatch.LengthOffset), rebuilt.Length - KafkaConstants.RecordBatch.PartitionLeaderEpochOffset);
        BinaryPrimitives.WriteInt32BigEndian(
            rebuilt.AsSpan(KafkaConstants.RecordBatch.LastOffsetDeltaOffset), kept.Max(record => record.OffsetDelta));
        BinaryPrimitives.WriteInt64BigEndian(
            rebuilt.AsSpan(KafkaConstants.RecordBatch.MaxTimestampOffset), kept.Max(record => timestamps.At(record.TimestampDelta)));
        BinaryPrimitives.WriteInt32BigEndian(rebuilt.AsSpan(KafkaConstants.RecordBatch.RecordsCountOffset), kept.Count);
        BinaryPrimitives.WriteUInt32BigEndian(
            rebuilt.AsSpan(KafkaConstants.RecordBatch.CrcOffset),
            Crc32C.Compute(rebuilt.AsSpan(KafkaConstants.RecordBatch.CrcStartOffset)));
        return rebuilt;
    }

    // Where the records of a batch are; false for a batch whose records are not what its header says, which stays as it is.
    private static bool TryRead(byte[] batch, out List<RecordAt> records, out ReadOnlySpan<byte> section)
    {
        records = [];
        section = default;
        if (batch.Length < KafkaConstants.RecordBatch.HeaderSize
            || batch[KafkaConstants.RecordBatch.MagicOffset] != KafkaConstants.Magic.V2)
            return false;

        try
        {
            section = Decompress(batch);
            var count = BinaryPrimitives.ReadInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.RecordsCountOffset));
            var position = 0;
            while (position < section.Length)
            {
                var start = position;
                var length = ReadSigned(section, ref position);
                var end = checked(position + length);
                position++; // attributes
                var timestampDelta = ReadSignedLong(section, ref position);
                var offsetDelta = ReadSigned(section, ref position);
                var keyLength = ReadSigned(section, ref position);
                var keyStart = position;
                position += Math.Max(keyLength, 0);
                var isTombstone = ReadSigned(section, ref position) < 0;
                if (length <= 0 || position > end || end > section.Length)
                    return false;

                records.Add(new RecordAt(start, end - start, timestampDelta, offsetDelta, keyStart, keyLength, isTombstone));
                position = end;
            }

            return records.Count == count;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Whatever a codec or a length that leads nowhere throws.
            return false;
        }
    }

    private static int ReadSigned(ReadOnlySpan<byte> section, ref int position)
        => checked((int)ReadSignedLong(section, ref position));

    private static long ReadSignedLong(ReadOnlySpan<byte> section, ref int position)
        => ZigZag.Decode((ulong)VarintCodec.ReadVarLong(section, ref position));

    private static ReadOnlySpan<byte> Decompress(byte[] batch)
    {
        var section = batch.AsSpan(KafkaConstants.RecordBatch.HeaderSize);
        var codec = CompressionCodec.GetCompressionTypeFromBatch(batch);
        if (codec == KafkaConstants.Compression.None)
            return section;

        var (buffer, length, isPooled) = CompressionCodec.DecompressPooled(section, codec);
        var decompressed = buffer.AsSpan(0, length).ToArray();
        if (isPooled)
            ArrayPool<byte>.Shared.Return(buffer);
        return decompressed;
    }
}

/// <summary>
/// Result of a compaction operation
/// </summary>
public sealed record CompactionResult(
    long RecordsRemoved,
    long BytesRemoved,
    int SegmentsCompacted)
{
    /// <summary>
    /// Number of partitions that were compacted
    /// </summary>
    public int PartitionsCompacted { get; init; }

    /// <summary>
    /// Number of partitions skipped due to dirty ratio threshold
    /// </summary>
    public int PartitionsSkipped { get; init; }

    /// <summary>
    /// Whether compaction was limited by MaxCompactionBytes
    /// </summary>
    public bool WasLimitedByMaxBytes { get; init; }

    /// <summary>
    /// Timestamp when compaction started
    /// </summary>
    public DateTimeOffset StartTime { get; init; }

    /// <summary>
    /// Duration of the compaction operation
    /// </summary>
    public TimeSpan Duration { get; init; }
}
