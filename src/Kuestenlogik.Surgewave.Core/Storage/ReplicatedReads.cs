using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Reads of a partition for a consumer, which end at the high watermark. A replica that copies the log, compaction and
/// a coordinator that takes up its state read to the end instead, with the methods of <see cref="IPartitionLog"/>.
/// </summary>
/// <remarks>The high watermark is always where a batch begins: it is the end of some replica's log.</remarks>
public static class ReplicatedReads
{
    /// <summary>As <see cref="IPartitionLog.ReadBatchesAsync"/>, up to the high watermark.</summary>
    /// <param name="log">The partition's log.</param>
    /// <param name="startOffset">The offset to start reading from.</param>
    /// <param name="maxBytes">Maximum number of bytes to read.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static async ValueTask<List<byte[]>> ReadReplicatedBatchesAsync(
        this IPartitionLog log, long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(log);
        if (startOffset >= log.HighWatermark)
            return [];

        var batches = await log.ReadBatchesAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        var highWatermark = log.HighWatermark;
        while (batches.Count > 0 && BaseOffsetOf(batches[^1]) >= highWatermark)
            batches.RemoveAt(batches.Count - 1);
        return batches;
    }

    /// <summary>As <see cref="IPartitionLog.ReadBatchesContiguousAsync"/>, up to the high watermark.</summary>
    /// <param name="log">The partition's log.</param>
    /// <param name="startOffset">The offset to start reading from.</param>
    /// <param name="maxBytes">Maximum number of bytes to read.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static async ValueTask<(ReadOnlyMemory<byte> Data, List<int> BatchOffsets)> ReadReplicatedBatchesContiguousAsync(
        this IPartitionLog log, long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(log);
        if (startOffset >= log.HighWatermark)
            return (ReadOnlyMemory<byte>.Empty, []);

        var (data, batchOffsets) = await log.ReadBatchesContiguousAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        return (UpTo(log.HighWatermark, data, batchOffsets), batchOffsets);
    }

    /// <summary>As <see cref="IPartitionLog.ReadContiguousAsync"/>, up to the high watermark.</summary>
    /// <param name="log">The partition's log.</param>
    /// <param name="startOffset">The offset to start reading from.</param>
    /// <param name="maxBytes">Maximum number of bytes to read.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static async ValueTask<ContiguousBatchRead> ReadReplicatedAsync(
        this IPartitionLog log, long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(log);
        if (startOffset >= log.HighWatermark)
            return ContiguousBatchRead.Empty;

        var read = await log.ReadContiguousAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        return new ContiguousBatchRead(UpTo(log.HighWatermark, read.Data, read.BatchOffsets), read.BatchOffsets, read.Lifetime);
    }

    private static ReadOnlyMemory<byte> UpTo(long highWatermark, ReadOnlyMemory<byte> data, List<int> batchOffsets)
    {
        while (batchOffsets.Count > 0 && BaseOffsetOf(data.Span[batchOffsets[^1]..]) >= highWatermark)
        {
            data = data[..batchOffsets[^1]];
            batchOffsets.RemoveAt(batchOffsets.Count - 1);
        }

        return data;
    }

    // What is too short for a batch is not one; what reads it says so.
    private static long BaseOffsetOf(ReadOnlySpan<byte> batch)
        => batch.Length < sizeof(long) ? -1 : BinaryPrimitives.ReadInt64BigEndian(batch);
}
