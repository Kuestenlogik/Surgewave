using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// How far record batches reach: in a buffer of them, and in offsets. In offsets that is its record count in a batch a producer wrote, and more than that in
/// a compacted one, whose records keep the offsets they had.
/// </summary>
public static class RecordBatchSpan
{
    /// <summary>
    /// The offsets from the base offset of <paramref name="batch"/>, which holds a batch header at least, to the end of
    /// it: what the next batch's base offset is ahead of this one's, or more where records in between are gone.
    /// </summary>
    public static int OffsetsOf(ReadOnlySpan<byte> batch) => Math.Max(
        BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.RecordsCountOffset..]),
        BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.LastOffsetDeltaOffset..]) + 1);

    /// <summary>
    /// The bytes of the whole batches at the start of <paramref name="data"/> that a read of <paramref name="maxBytes"/>
    /// returns: the first of them whatever its size, as Kafka's fetch does. A reader that asks for less than a batch
    /// would otherwise never get past it (#303).
    /// </summary>
    public static int WholeBatchesIn(ReadOnlySpan<byte> data, int maxBytes)
    {
        var end = 0;
        while (end + KafkaConstants.RecordBatch.PartitionLeaderEpochOffset <= data.Length)
        {
            var size = SizeOf(data[end..]);
            if (size > data.Length - end || (end > 0 && size > maxBytes - end))
                break;
            end += (int)size;
        }

        return end;
    }

    /// <summary>The bytes of the batch that starts with <paramref name="start"/>: its base offset and its length at least.</summary>
    public static long SizeOf(ReadOnlySpan<byte> start) => KafkaConstants.RecordBatch.PartitionLeaderEpochOffset
        + Math.Max(0L, BinaryPrimitives.ReadInt32BigEndian(start[KafkaConstants.RecordBatch.LengthOffset..]));
}
