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
