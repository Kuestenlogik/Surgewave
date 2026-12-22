using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// How many offsets a record batch spans. That is its record count in a batch a producer wrote, and more than that in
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
}
