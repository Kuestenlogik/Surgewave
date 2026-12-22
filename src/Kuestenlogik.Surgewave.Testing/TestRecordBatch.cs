using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Testing;

/// <summary>
/// Builds a record batch as a producer does: a v2 header and the records it counts, with a checksum over both.
/// </summary>
/// <remarks>
/// For a test that produces to a broker. A header over an empty records section, which tests used to build, is no
/// batch a broker takes: it checks the records against the header before it appends them (#323). Every argument has
/// the value a plain producer writes; a test that wants a batch the broker must refuse changes the one it is about.
/// </remarks>
public static class TestRecordBatch
{
    /// <summary>The time every batch is stamped with.</summary>
    public const long Timestamp = 1_700_000_000_000;

    /// <summary>
    /// A batch of <paramref name="recordCount"/> records with the keys <c>k0</c>, <c>k1</c>… and the values
    /// <c>v0</c>, <c>v1</c>….
    /// </summary>
    /// <param name="recordCount">The records the batch holds.</param>
    /// <param name="baseOffset">The base offset the producer wrote; a broker assigns its own.</param>
    /// <param name="producerId">The producer id, -1 for a producer that is not idempotent.</param>
    /// <param name="producerEpoch">The producer epoch.</param>
    /// <param name="baseSequence">The sequence of the first record.</param>
    /// <param name="attributes">The batch attributes but for the codec: transactional, control.</param>
    /// <param name="compression">The codec of the records section, <see cref="KafkaConstants.Compression"/>.</param>
    /// <param name="withKeys">False for records without a key.</param>
    /// <param name="offsetDeltaOf">The offset delta of the record at an index, where it is not the index.</param>
    /// <param name="countInHeader">The count the header claims, where it is not <paramref name="recordCount"/>.</param>
    /// <param name="lastOffsetDelta">The last offset delta the header claims, where it is not the count less one.</param>
    /// <param name="magic">The magic byte.</param>
    /// <param name="timestamp">The timestamp of the first record.</param>
    /// <param name="timestampDeltaOf">How much later the record at an index is.</param>
    public static byte[] Create(
        int recordCount = 1,
        long baseOffset = 0,
        long producerId = -1,
        short producerEpoch = -1,
        int baseSequence = -1,
        short attributes = 0,
        int compression = KafkaConstants.Compression.None,
        bool withKeys = true,
        Func<int, int>? offsetDeltaOf = null,
        int? countInHeader = null,
        int? lastOffsetDelta = null,
        byte magic = 2,
        long timestamp = Timestamp,
        Func<int, long>? timestampDeltaOf = null)
    {
        var records = new List<byte>();
        for (var index = 0; index < recordCount; index++)
        {
            var record = new List<byte> { 0 }; // attributes
            WriteVarint(record, timestampDeltaOf?.Invoke(index) ?? 0);
            WriteVarint(record, offsetDeltaOf?.Invoke(index) ?? index);
            if (withKeys)
                WriteBytes(record, $"k{index}");
            else
                WriteVarint(record, -1);
            WriteBytes(record, $"v{index}");
            WriteVarint(record, 0); // headers

            WriteVarint(records, record.Count);
            records.AddRange(record);
        }

        var section = compression == KafkaConstants.Compression.None
            ? records.ToArray()
            : CompressionCodec.Compress(records.ToArray(), compression);

        var batch = new byte[KafkaConstants.RecordBatch.HeaderSize + section.Length];
        BinaryPrimitives.WriteInt64BigEndian(batch, baseOffset);
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.LengthOffset), batch.Length - 12);
        batch[KafkaConstants.RecordBatch.MagicOffset] = magic;
        BinaryPrimitives.WriteInt16BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.AttributesOffset), (short)((ushort)attributes | (uint)compression));
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.LastOffsetDeltaOffset), lastOffsetDelta ?? recordCount - 1);
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.BaseTimestampOffset), timestamp);
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.MaxTimestampOffset), timestamp + Enumerable.Range(0, recordCount).Select(i => timestampDeltaOf?.Invoke(i) ?? 0).DefaultIfEmpty().Max());
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.ProducerIdOffset), producerId);
        BinaryPrimitives.WriteInt16BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.ProducerEpochOffset), producerEpoch);
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.BaseSequenceOffset), baseSequence);
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.RecordsCountOffset), countInHeader ?? recordCount);
        section.CopyTo(batch, KafkaConstants.RecordBatch.HeaderSize);
        Stamp(batch);
        return batch;
    }

    /// <summary>Writes the checksum of <paramref name="batch"/> into its header: after a test has changed a byte of it.</summary>
    public static void Stamp(byte[] batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        BinaryPrimitives.WriteUInt32BigEndian(
            batch.AsSpan(KafkaConstants.RecordBatch.CrcOffset),
            Crc32C.Compute(batch.AsSpan(KafkaConstants.RecordBatch.CrcStartOffset)));
    }

    private static void WriteBytes(List<byte> to, string text)
    {
        var bytes = System.Text.Encoding.UTF8.GetBytes(text);
        WriteVarint(to, bytes.Length);
        to.AddRange(bytes);
    }

    // A zigzag varint, as a record's fields are written.
    private static void WriteVarint(List<byte> to, long value)
    {
        var raw = (ulong)((value << 1) ^ (value >> 63));
        while (raw >= 0x80)
        {
            to.Add((byte)(raw | 0x80));
            raw >>= 7;
        }

        to.Add((byte)raw);
    }
}
