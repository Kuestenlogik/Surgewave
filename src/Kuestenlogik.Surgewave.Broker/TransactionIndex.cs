using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Tracks transaction state per partition for proper READ_COMMITTED isolation.
///
/// Key concepts:
/// - In-flight transactions: Started but not yet committed/aborted
/// - LSO (Last Stable Offset): Highest offset where all prior transactions are complete
/// - Aborted transactions: Track producer IDs that aborted so we can skip their messages
///
/// For READ_COMMITTED:
/// - Consumer only sees messages up to LSO
/// - Messages from aborted transactions are skipped
/// </summary>
/// <remarks>
/// The partition's log knows this from its own batches (<see cref="ProducerHistory"/>), also after a restart and where this
/// broker followed another leader before. What is kept here is for the batches that go elsewhere than into this broker's log.
/// </remarks>
/// <param name="logs">The logs of the broker.</param>
public sealed class TransactionIndex(LogManager? logs = null) : ITransactionOutcomes
{
    private readonly ChangeSignal _ended = new();

    /// <inheritdoc />
    public Task Ended => _ended.Next;

    /// <summary>
    /// Tracks in-flight transactions per partition.
    /// Key: TopicPartition
    /// Value: Dictionary of ProducerId -> first transactional batch offset
    /// </summary>
    private readonly ConcurrentDictionary<TopicPartition, ConcurrentDictionary<long, long>>
        _inFlightTransactions = new();

    /// <summary>
    /// Tracks aborted transactions per partition.
    /// Key: TopicPartition
    /// Value: Set of AbortedTransaction (ProducerId + offset range)
    /// </summary>
    private readonly ConcurrentDictionary<TopicPartition, ConcurrentBag<AbortedTransaction>>
        _abortedTransactions = new();

    /// <summary>
    /// Records that a transactional batch was written to a partition.
    /// Called when a Produce with transactional flag is processed.
    /// </summary>
    public void RecordTransactionalBatch(TopicPartition partition, long producerId, long baseOffset)
    {
        if (HistoryOf(partition)?.HasOpenTransaction(producerId) == true)
            return;

        var partitionTxns = _inFlightTransactions.GetOrAdd(partition, _ => new ConcurrentDictionary<long, long>());

        // Only record the first offset for this producer's transaction
        partitionTxns.TryAdd(producerId, baseOffset);
    }

    /// <summary>
    /// Called when a transaction is committed.
    /// Advances LSO past all offsets from this producer.
    /// </summary>
    public void CommitTransaction(long producerId, IEnumerable<TopicPartition> partitions, long commitOffset)
    {
        foreach (var partition in partitions)
        {
            if (_inFlightTransactions.TryGetValue(partition, out var partitionTxns))
            {
                partitionTxns.TryRemove(producerId, out _);
            }
        }
        _ended.Notify();
    }

    /// <summary>
    /// Called when a transaction is aborted.
    /// Records the abort so READ_COMMITTED consumers can skip these messages.
    /// </summary>
    public void AbortTransaction(long producerId, IEnumerable<TopicPartition> partitions, long abortOffset)
    {
        foreach (var partition in partitions)
        {
            // The aborted range runs from the transaction's first batch on this partition to its abort marker; a
            // producer that wrote nothing here in the transaction has nothing to hide.
            if (_inFlightTransactions.TryGetValue(partition, out var partitionTxns)
                && partitionTxns.TryGetValue(producerId, out var firstOffset))
            {
                var abortedTxns = _abortedTransactions.GetOrAdd(partition, _ => new ConcurrentBag<AbortedTransaction>());
                abortedTxns.Add(new AbortedTransaction
                {
                    ProducerId = producerId,
                    FirstOffset = firstOffset,
                    LastOffset = abortOffset,
                });
                // Only now: a reader that finds no open transaction takes the records for committed ones.
                partitionTxns.TryRemove(producerId, out _);
            }
        }
        _ended.Notify();
    }

    /// <summary>
    /// Get the Last Stable Offset for a partition.
    /// For READ_COMMITTED, only messages up to LSO should be returned.
    /// </summary>
    public long GetLastStableOffset(TopicPartition partition, long highWatermark)
    {
        // The start of the earliest open transaction, or the high watermark without one. Read as it is, one entry after
        // the other: the last transaction can end between a question whether there are any and one for the first, and
        // the fetch that asked was answered with an internal error.
        var stable = highWatermark;
        if (_inFlightTransactions.TryGetValue(partition, out var partitionTxns))
        {
            foreach (var (_, firstOffset) in partitionTxns)
                stable = Math.Min(stable, firstOffset);
        }

        return HistoryOf(partition)?.LastStableOffset(stable) ?? stable;
    }

    /// <summary>
    /// Get list of aborted transactions that overlap with the offset range.
    /// Used to tell consumers which messages to skip.
    /// </summary>
    public List<AbortedTransaction> GetAbortedTransactions(TopicPartition partition, long startOffset, long endOffset)
    {
        if (!_abortedTransactions.TryGetValue(partition, out var abortedTxns))
        {
            return [];
        }

        // Return aborted transactions that might overlap with the requested range
        return abortedTxns
            .Where(at => at.FirstOffset <= endOffset)
            .ToList();
    }

    /// <summary>
    /// Check if a batch from a specific producer should be filtered out (was aborted).
    /// </summary>
    public bool IsBatchAborted(TopicPartition partition, long producerId, long batchBaseOffset)
    {
        if (HistoryOf(partition)?.IsAborted(producerId, batchBaseOffset) == true)
            return true;

        if (!_abortedTransactions.TryGetValue(partition, out var abortedTxns))
        {
            return false;
        }

        // Check if this producer has an aborted transaction that includes this offset. The range ends at the abort
        // marker: the producer's batches after it belong to a later transaction.
        return abortedTxns.Any(at =>
            at.ProducerId == producerId &&
            batchBaseOffset >= at.FirstOffset &&
            batchBaseOffset < at.LastOffset);
    }

    /// <summary>
    /// Filter batches for READ_COMMITTED isolation.
    /// - Only return batches up to LSO
    /// - Filter out control batches
    /// - Filter out aborted transaction batches
    /// </summary>
    public List<byte[]> FilterForReadCommitted(
        TopicPartition partition,
        List<byte[]> batches,
        long highWatermark)
    {
        var lso = GetLastStableOffset(partition, highWatermark);
        var result = new List<byte[]>();

        foreach (var batch in batches)
        {
            // Skip control batches (transaction markers) - they're internal
            if (CompressionCodec.IsControlBatch(batch))
                continue;

            // Get batch base offset
            var batchOffset = GetBatchBaseOffset(batch);

            // Skip batches beyond LSO (uncommitted transactions)
            if (batchOffset >= lso)
                continue;

            // Check if this is a transactional batch that was aborted
            if (CompressionCodec.IsTransactional(batch))
            {
                var (producerId, _, _, _) = CompressionCodec.GetIdempotenceInfo(batch);

                if (IsBatchAborted(partition, producerId, batchOffset))
                    continue; // Skip aborted transaction batches
            }

            result.Add(batch);
        }

        return result;
    }

    /// <summary>
    /// Filter batches for READ_UNCOMMITTED isolation.
    /// - Only filter out control batches
    /// </summary>
    public List<byte[]> FilterForReadUncommitted(List<byte[]> batches)
    {
        var result = new List<byte[]>();

        foreach (var batch in batches)
        {
            // Skip control batches (transaction markers) - they're internal
            if (CompressionCodec.IsControlBatch(batch))
                continue;

            result.Add(batch);
        }

        return result;
    }

    private ProducerHistory? HistoryOf(TopicPartition partition) => logs?.GetLog(partition)?.Producers;

    private static long GetBatchBaseOffset(byte[] batch)
    {
        if (batch.Length < 8)
            return 0;

        return System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(batch.AsSpan(0, 8));
    }
}

/// <summary>
/// Represents an aborted transaction for a specific producer.
/// </summary>
public record struct AbortedTransaction
{
    /// <summary>Id of the producer.</summary>
    public long ProducerId { get; init; }

    /// <summary>Offset of the transaction's first record.</summary>
    public long FirstOffset { get; init; }

    /// <summary>The offset of the abort marker that ended the transaction.</summary>
    public long LastOffset { get; init; }
}
