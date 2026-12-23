using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Abstraction for a partition log. Implemented by PartitionLog (persistent/memory segment-based)
/// and EphemeralPartitionLog (ring-buffer, no persistence).
/// </summary>
public interface IPartitionLog : IDisposable
{
    /// <summary>Gets the topic and partition this log belongs to.</summary>
    TopicPartition TopicPartition { get; }

    /// <summary>Gets the next offset that will be assigned to an appended record.</summary>
    long NextOffset { get; }

    /// <summary>
    /// Gets the high watermark, the offset behind the last record a consumer may read: the end of the log, or, once it is
    /// held, what the in-sync replicas have as well.
    /// </summary>
    long HighWatermark { get; }

    /// <summary>Gets the earliest available offset (may advance due to retention policies).</summary>
    long LogStartOffset { get; }

    /// <summary>Gets the total size of the log in bytes across all segments.</summary>
    long TotalSize { get; }

    /// <summary>Appends a record batch to the log.</summary>
    /// <param name="recordBatch">The raw record batch bytes.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The base offset assigned to the batch.</returns>
    ValueTask<long> AppendBatchAsync(byte[] recordBatch, CancellationToken cancellationToken = default);

    /// <summary>Appends a slice of a record batch buffer to the log (zero-copy for pooled buffers).</summary>
    /// <param name="buffer">The buffer containing the record batch.</param>
    /// <param name="offset">The start offset within the buffer.</param>
    /// <param name="length">The number of bytes to append.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The base offset assigned to the batch.</returns>
    ValueTask<long> AppendBatchAsync(byte[] buffer, int offset, int length, CancellationToken cancellationToken = default);

    /// <summary>Appends a slice of a record batch buffer with explicit CRC handling (#85).</summary>
    /// <param name="buffer">The buffer containing the record batch.</param>
    /// <param name="offset">The start offset within the buffer.</param>
    /// <param name="length">The number of bytes to append.</param>
    /// <param name="crcMode">
    /// <see cref="BatchCrcMode.Validate"/> checks the producer's CRC and rejects corrupt batches;
    /// <see cref="BatchCrcMode.Trusted"/> skips the pass for serializer-fresh bytes;
    /// <see cref="BatchCrcMode.Recompute"/> keeps the legacy overwrite.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The base offset assigned to the batch.</returns>
    ValueTask<long> AppendBatchAsync(byte[] buffer, int offset, int length, BatchCrcMode crcMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends a record batch at a specific target offset (for offset-preserving geo-replication).
    /// The target offset must be greater than or equal to the current <see cref="NextOffset"/>.
    /// </summary>
    /// <param name="recordBatch">The raw record batch bytes.</param>
    /// <param name="targetOffset">The target offset to assign.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The base offset assigned to the batch.</returns>
    ValueTask<long> AppendBatchAtOffsetAsync(byte[] recordBatch, long targetOffset, CancellationToken cancellationToken = default);

    /// <summary>
    /// Offset-preserving append of a SLICE of a buffer (one batch of a split replication fetch
    /// section) with explicit CRC handling (#85). <see cref="BatchCrcMode.Validate"/> checks the
    /// batch's own CRC and rejects corruption; <see cref="BatchCrcMode.Recompute"/> keeps the legacy
    /// overwrite. <paramref name="targetOffset"/> must be &gt;= <see cref="NextOffset"/> — a larger
    /// value is a valid sparse gap.
    /// </summary>
    ValueTask<long> AppendBatchAtOffsetAsync(
        byte[] buffer, int offset, int length, long targetOffset, BatchCrcMode crcMode, CancellationToken cancellationToken = default);

    /// <summary>Reads record batches starting from the specified offset.</summary>
    /// <param name="startOffset">The offset to start reading from.</param>
    /// <param name="maxBytes">Maximum number of bytes to read (default: 1MB).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A list of raw record batch byte arrays.</returns>
    ValueTask<List<byte[]>> ReadBatchesAsync(long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default);

    /// <summary>Reads record batches as a single contiguous memory block for zero-copy fetch.</summary>
    /// <param name="startOffset">The offset to start reading from.</param>
    /// <param name="maxBytes">Maximum number of bytes to read (default: 1MB).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The contiguous data and batch boundary offsets within it.</returns>
    ValueTask<(ReadOnlyMemory<byte> Data, List<int> BatchOffsets)> ReadBatchesContiguousAsync(long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default);

    /// <summary>
    /// Contiguous read that keeps the underlying storage lease alive instead of copying it into a
    /// fresh array (#78). The data is only valid until the returned read is disposed — see
    /// <see cref="ContiguousBatchRead"/>.
    /// <para>
    /// The default implementation delegates to <see cref="ReadBatchesContiguousAsync"/> and returns
    /// a lease-free read, so implementations that cannot borrow keep working unchanged.
    /// </para>
    /// </summary>
    async ValueTask<ContiguousBatchRead> ReadContiguousAsync(long startOffset, int maxBytes = 1048576, CancellationToken cancellationToken = default)
    {
        var (data, batchOffsets) = await ReadBatchesContiguousAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        return new ContiguousBatchRead(data, batchOffsets);
    }

    /// <summary>
    /// Waits for a record to be written at the specified offset, whether or not consumers may read it yet: what a
    /// replica that copies this log waits for.
    /// </summary>
    /// <param name="offset">The offset to wait for.</param>
    /// <param name="timeout">Maximum time to wait.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>True if the record is there; false if the timeout elapsed.</returns>
    Task<bool> WaitForAppendAsync(long offset, TimeSpan timeout, CancellationToken cancellationToken = default)
        => WaitForDataAsync(offset, timeout, cancellationToken);

    /// <summary>
    /// Other replicas are in sync from now on: the high watermark stays where it is until
    /// <see cref="AdvanceHighWatermark"/> says that they have more.
    /// </summary>
    void HoldHighWatermark()
    {
    }

    /// <summary>The in-sync replicas have the records before <paramref name="offset"/>. Does nothing where the high watermark is not held.</summary>
    /// <param name="offset">The offset behind the last record they all have.</param>
    void AdvanceHighWatermark(long offset)
    {
    }

    /// <summary>No other replica is in sync: the high watermark is the end of the log again.</summary>
    void ReleaseHighWatermark()
    {
    }

    /// <summary>
    /// Whether the high watermark is past what this leader took over. Before that it can be behind what consumers have
    /// read already, so it is no answer to where the log ends for them.
    /// </summary>
    bool IsHighWatermarkKnown => true;

    /// <summary>Waits for data to become available to consumers at the specified offset.</summary>
    /// <param name="offset">The offset to wait for.</param>
    /// <param name="timeout">Maximum time to wait.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>True if data is available; false if the timeout elapsed.</returns>
    Task<bool> WaitForDataAsync(long offset, TimeSpan timeout, CancellationToken cancellationToken = default);

    /// <summary>Finds the offset of the first record with a timestamp at or after the target.</summary>
    /// <param name="targetTimestamp">The target timestamp in Unix milliseconds.</param>
    /// <returns>The matching offset, or null if no matching record exists.</returns>
    long? FindOffsetByTimestamp(long targetTimestamp);

    /// <summary>What the batches of the log tell about their producers, or null for a log that does not note it.</summary>
    ProducerHistory? Producers => null;

    /// <summary>
    /// The leader epoch of the last record, or -1 where the log does not know: it is not replicated, or has only records
    /// of a version that did not note it.
    /// </summary>
    int LastLeaderEpoch => -1;

    /// <summary>
    /// Where the records of a leader epoch end in this log, or those of the last epoch before it that this log has
    /// records of (KIP-101). Null where the log does not know.
    /// </summary>
    /// <param name="epoch">The leader epoch.</param>
    EpochEnd? EndOfLeaderEpoch(int epoch) => null;

    /// <summary>This broker leads the partition from now on: what is appended is of <paramref name="leaderEpoch"/>.</summary>
    /// <param name="leaderEpoch">The epoch of the leader.</param>
    void Lead(int leaderEpoch)
    {
    }

    /// <summary>This broker copies the partition from now on: what is appended is of the epoch its batch names.</summary>
    void Follow()
    {
    }

    /// <summary>
    /// Drops the records from <paramref name="offset"/> on, which the leader does not have. A log that cannot, or that
    /// leads itself, keeps them.
    /// </summary>
    /// <param name="offset">The first offset to drop.</param>
    /// <returns>
    /// The end of the log. It is behind the offset where not everything could be dropped yet, because a reader holds a
    /// file open; dropping it again goes on from there.
    /// </returns>
    long DropFrom(long offset) => NextOffset;

    /// <summary>
    /// Drops all records and goes on at <paramref name="offset"/>: the leader has none any more of what follows on the
    /// last one here.
    /// </summary>
    /// <param name="offset">The offset of the next record.</param>
    /// <returns>The end of the log, <paramref name="offset"/> where all could be dropped.</returns>
    long RestartAt(long offset) => NextOffset;
}
