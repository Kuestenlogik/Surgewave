using System.Buffers;
using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>One record of a produced batch that the broker does not take: its index in the batch and why.</summary>
public readonly record struct ProducedRecordError(int RecordIndex, string Message);

/// <summary>
/// What <see cref="ProducedBatchValidator"/> found: nothing, or why the batch is refused and, where single records
/// are at fault, which.
/// </summary>
public sealed class ProducedBatchRefusal(string message, IReadOnlyList<ProducedRecordError> recordErrors, bool isForTimestamps = false)
{
    /// <summary>Whether a record's timestamp is the reason, which has an error code of its own (#328).</summary>
    public bool IsForTimestamps { get; } = isForTimestamps;

    /// <summary>Why the batch is refused.</summary>
    public string Message { get; } = message;

    /// <summary>The records at fault, <see cref="ProducedBatchValidator.MaxRecordErrors"/> at most; empty where the batch as a whole is.</summary>
    public IReadOnlyList<ProducedRecordError> RecordErrors { get; } = recordErrors;
}

/// <summary>
/// Checks a record batch a client produced before it is appended, as Kafka's LogValidator does (#323).
/// </summary>
/// <remarks>
/// <para>
/// A produced batch was checked for its frame, its codec and its checksum, and appended. What its header says of its
/// records, and the records themselves, were taken on trust: a client could write a control batch — a transaction's
/// commit or abort marker — or a batch whose header counts other records than it holds, or whose records carry
/// offset deltas out of order. Readers of the log compute a record's offset from its delta and a batch's last offset
/// from its header, and rely on both.
/// </para>
/// <para>
/// The batch: magic 2, a count of at least one that is the last offset delta plus one, no control batch, and a
/// sequence where there is a producer id. The records: each as long as it says, all of them and nothing after them,
/// with the offset deltas 0 to count-1 in order, and a key where the topic is compacted. A compressed batch is
/// decompressed for it, as Kafka's broker decompresses it.
/// </para>
/// <para>
/// The timestamps (#328): each within what the topic takes, unless the broker stamps the batch itself. A producer does
/// not write the append time, so a batch that claims to carry it is refused.
/// </para>
/// </remarks>
public static class ProducedBatchValidator
{
    /// <summary>
    /// The record errors after which a batch is not looked at further: it is refused anyway, and that many are
    /// reported, as by Kafka.
    /// </summary>
    public const int MaxRecordErrors = 3;

    private const byte MagicV2 = 2;

    // What a record without a timestamp carries.
    private const long NoTimestamp = -1;

    /// <summary>
    /// Null where the batch may be appended, the refusal otherwise. <paramref name="batch"/> is exactly one batch
    /// of a codec the broker has.
    /// </summary>
    public static ProducedBatchRefusal? Validate(ReadOnlySpan<byte> batch, bool compactedTopic)
        => Validate(batch, compactedTopic, TimestampRules.Unbounded, now: 0);

    /// <inheritdoc cref="Validate(ReadOnlySpan{byte}, bool)"/>
    /// <param name="batch">The batch.</param>
    /// <param name="compactedTopic">Whether its records need a key.</param>
    /// <param name="timestamps">What the topic takes for their timestamps.</param>
    /// <param name="now">The time the timestamps are held against, in Unix milliseconds.</param>
    public static ProducedBatchRefusal? Validate(ReadOnlySpan<byte> batch, bool compactedTopic, TimestampRules timestamps, long now)
    {
        if (batch.Length < KafkaConstants.RecordBatch.HeaderSize)
            return Refuse("The batch is shorter than a record batch header");

        var magic = batch[KafkaConstants.RecordBatch.MagicOffset];
        if (magic != MagicV2)
            return Refuse($"Produce requests are only allowed to contain record batches with magic version 2, not {magic}");

        var attributes = BinaryPrimitives.ReadInt16BigEndian(batch[KafkaConstants.RecordBatch.AttributesOffset..]);
        var lastOffsetDelta = BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.LastOffsetDeltaOffset..]);
        var producerId = BinaryPrimitives.ReadInt64BigEndian(batch[KafkaConstants.RecordBatch.ProducerIdOffset..]);
        var baseSequence = BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.BaseSequenceOffset..]);
        var count = BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.RecordsCountOffset..]);

        if (lastOffsetDelta < 0)
            return Refuse($"Batch has an invalid offset range: its last offset delta is {lastOffsetDelta}");
        if (count <= 0)
            return Refuse($"Invalid reported count for record batch: {count}");
        if ((long)lastOffsetDelta + 1 != count)
            return Refuse($"Inconsistent batch offset range (last offset delta {lastOffsetDelta}) and count of records {count}");
        if (KafkaConstants.Attributes.IsControlBatch(attributes))
            return Refuse("Clients are not allowed to write control records");
        if (producerId >= 0 && baseSequence < 0)
            return Refuse($"Invalid sequence number {baseSequence} in record batch with producerId {producerId}");

        if (KafkaConstants.Attributes.IsLogAppendTime(attributes))
            return new ProducedBatchRefusal("Producer should not set timestamp type to LogAppendTime.", [], isForTimestamps: true);

        var baseTimestamp = BinaryPrimitives.ReadInt64BigEndian(batch[KafkaConstants.RecordBatch.BaseTimestampOffset..]);
        var range = timestamps.IsAppendTime ? (long.MinValue, long.MaxValue) : timestamps.RangeAt(now);
        var records = batch[KafkaConstants.RecordBatch.HeaderSize..];
        var compression = attributes & KafkaConstants.Compression.Mask;
        if (compression == KafkaConstants.Compression.None)
            return ValidateRecords(records, count, compactedTopic, baseTimestamp, range);

        byte[]? rented = null;
        try
        {
            int length;
            bool pooled;
            try
            {
                (rented, length, pooled) = CompressionCodec.DecompressPooled(records, compression);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return Refuse($"The records of the batch cannot be decompressed: {ex.Message}");
            }

            var refusal = ValidateRecords(rented.AsSpan(0, length), count, compactedTopic, baseTimestamp, range);
            if (!pooled)
                rented = null;
            return refusal;
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static ProducedBatchRefusal? ValidateRecords(
        ReadOnlySpan<byte> records, int count, bool compactedTopic, long baseTimestamp, (long Earliest, long Latest) range)
    {
        var timestampOutOfRange = false;
        List<ProducedRecordError>? errors = null;
        var position = 0;
        for (var index = 0; index < count; index++)
        {
            // A record: its length, then attributes (one byte), timestamp delta, offset delta, key length, and the
            // rest, which its length skips.
            if (!TryReadVarint(records, ref position, out var length) || length <= 0 || length > records.Length - position)
                return Refuse($"Record {index} of {count} is not there in full: the batch ends before it does");

            var end = position + (int)length;
            var at = position + 1;
            if (!TryReadVarint(records[..end], ref at, out var timestampDelta)
                || !TryReadVarint(records[..end], ref at, out var offsetDelta)
                || !TryReadVarint(records[..end], ref at, out var keyLength))
            {
                return Refuse($"Record {index} is shorter than its fields");
            }

            if (offsetDelta != index)
                (errors ??= []).Add(new ProducedRecordError(index, $"Record {index} has offset delta {offsetDelta} but expected {index}"));
            else if (compactedTopic && keyLength < 0)
                (errors ??= []).Add(new ProducedRecordError(index, CompactedTopicKeys.Refusal));
            else if (baseTimestamp + timestampDelta is var timestamp && timestamp != NoTimestamp && (timestamp < range.Earliest || timestamp > range.Latest))
            {
                timestampOutOfRange = true;
                (errors ??= []).Add(new ProducedRecordError(
                    index,
                    $"Timestamp {timestamp} of message with offset {index} is out of range. The timestamp should be within [{range.Earliest}, {range.Latest}]"));
            }

            if (errors is { Count: >= MaxRecordErrors })
                break;

            position = end;
        }

        if (errors is not null)
        {
            // Kafka reports a batch with one record like this under this error, whatever else is wrong with it.
            if (timestampOutOfRange)
                return new ProducedBatchRefusal("One or more records have been rejected due to invalid timestamp", errors, isForTimestamps: true);

            var total = errors.Count >= MaxRecordErrors ? $"at least {errors.Count}" : errors.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
            return new ProducedBatchRefusal(
                $"One or more records have been rejected due to {total} record errors in total: {string.Join("; ", errors.Select(e => e.Message))}",
                errors);
        }

        return position == records.Length
            ? null
            : Refuse($"The batch holds {records.Length - position} bytes after the {count} records it counts");
    }

    private static ProducedBatchRefusal Refuse(string message) => new(message, []);

    // A zigzag varint of at most 64 bits; false where the data ends inside it or it is longer than that.
    private static bool TryReadVarint(ReadOnlySpan<byte> data, ref int position, out long value)
    {
        ulong raw = 0;
        var shift = 0;
        while (position < data.Length && shift <= 63)
        {
            var b = data[position++];
            raw |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                value = (long)(raw >> 1) ^ -(long)(raw & 1);
                return true;
            }

            shift += 7;
        }

        value = 0;
        return false;
    }
}
