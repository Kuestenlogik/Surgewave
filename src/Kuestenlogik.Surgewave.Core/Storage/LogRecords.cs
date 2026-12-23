using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The records of a partition from an offset on, for a reader that hands out payloads and not record batches: the
/// MQTT, AMQP and WebSocket adapters and the queue view (#333).
/// </summary>
/// <remarks>
/// These readers took each batch of the log for one message: its bytes, header and all, were the body they
/// delivered, and the next offset was the last plus one — which is true of a batch of one record alone. A batch a
/// Kafka producer wrote holds many, and compresses them.
/// </remarks>
public static class LogRecords
{
    private const short ControlBatch = 0x20;

    private static readonly RecordBatchSerializer Parser = new(NullLogger<RecordBatchSerializer>.Instance);

    /// <summary>
    /// The records of <paramref name="batches"/> at or after <paramref name="fromOffset"/>, in order. A control
    /// batch — a transaction's commit or abort marker — holds no record of a client's.
    /// </summary>
    public static List<Message> From(IReadOnlyList<byte[]> batches, long fromOffset)
    {
        ArgumentNullException.ThrowIfNull(batches);
        var records = new List<Message>();
        foreach (var batch in batches)
        {
            if (batch.Length < KafkaConstants.RecordBatch.HeaderSize)
                continue;
            var attributes = BinaryPrimitives.ReadInt16BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.AttributesOffset));
            if ((attributes & ControlBatch) != 0)
                continue;

            foreach (var record in Parser.ParseRecordBatch(batch))
            {
                // A batch is read whole: the one that holds the offset asked for starts before it.
                if (record.Offset >= fromOffset)
                    records.Add(record);
            }
        }

        return records;
    }

    /// <summary>
    /// Reads the committed records of <paramref name="log"/> from an offset on (#335): none of a transaction that is
    /// open still, where the read ends, and none of an aborted one.
    /// </summary>
    /// <param name="log">The partition's log.</param>
    /// <param name="fromOffset">The offset to start at; one before the start of the log is the start.</param>
    /// <param name="maxBytes">How many bytes of batches to read.</param>
    /// <param name="outcomes">How transactions ended; absent on a broker without any.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    public static async ValueTask<CommittedRead> ReadCommittedAsync(
        IPartitionLog log, long fromOffset, int maxBytes, ITransactionOutcomes? outcomes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(log);
        fromOffset = Math.Max(fromOffset, log.LogStartOffset);

        // Asked before the read: a transaction that begins meanwhile is past this high watermark, and one that ends
        // meanwhile is known as ended before the read.
        var highWatermark = log.HighWatermark;
        var stable = outcomes?.GetLastStableOffset(log.TopicPartition, highWatermark) ?? long.MaxValue;
        if (fromOffset >= stable)
            return new CommittedRead([], fromOffset, stable < highWatermark);

        var batches = await log.ReadReplicatedBatchesAsync(fromOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        if (outcomes is null)
            return new CommittedRead(From(batches, fromOffset), NextOffset(batches, fromOffset), AwaitsOutcome: false);

        var settled = batches
            .TakeWhile(b => b.Length < KafkaConstants.RecordBatch.HeaderSize || BinaryPrimitives.ReadInt64BigEndian(b) < stable)
            .ToList();
        var committed = settled
            .Where(b => b.Length < KafkaConstants.RecordBatch.HeaderSize
                || !outcomes.IsBatchAborted(log.TopicPartition, TransactionalBatches.TransactionalProducerOf(b), BinaryPrimitives.ReadInt64BigEndian(b)))
            .ToList();
        return new CommittedRead(
            From(committed, fromOffset), NextOffset(settled, fromOffset), settled.Count < batches.Count && stable < highWatermark);
    }

    /// <summary>
    /// The offset to read on from after <paramref name="batches"/>: past the last offset of the last of them, a
    /// control batch included, or <paramref name="fromOffset"/> where there is none.
    /// </summary>
    public static long NextOffset(IReadOnlyList<byte[]> batches, long fromOffset)
    {
        ArgumentNullException.ThrowIfNull(batches);
        var next = fromOffset;
        foreach (var batch in batches)
        {
            if (batch.Length < KafkaConstants.RecordBatch.HeaderSize)
                continue;
            var baseOffset = BinaryPrimitives.ReadInt64BigEndian(batch);
            var lastOffsetDelta = BinaryPrimitives.ReadInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.LastOffsetDeltaOffset));
            next = Math.Max(next, baseOffset + lastOffsetDelta + 1);
        }

        return next;
    }
}

/// <summary>What <see cref="LogRecords.ReadCommittedAsync"/> read.</summary>
/// <param name="Records">The committed records, in order.</param>
/// <param name="NextOffset">The offset to read on from.</param>
/// <param name="AwaitsOutcome">Whether the read ended at a transaction that is open still.</param>
public readonly record struct CommittedRead(IReadOnlyList<Message> Records, long NextOffset, bool AwaitsOutcome);
