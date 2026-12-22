namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The produce path of a protocol adapter that is handed a payload and not a record batch: MQTT, AMQP and
/// WebSocket (#333).
/// </summary>
/// <remarks>
/// These adapters handed the bytes a client published to the log as if they were a Kafka record batch. The log
/// writes the base offset and the checksum into the batch header's places and reads the record count from it, so
/// what was stored was the payload with its first bytes overwritten, and no record a consumer of any protocol could
/// read. Here the payload becomes the value of one record of a batch the broker writes, behind the questions the
/// other produce paths ask: is there such a topic, does this broker lead the partition, does the topic take a
/// record without a key.
/// </remarks>
public interface IPayloadProducer
{
    /// <summary>
    /// Appends one record with <paramref name="key"/> and <paramref name="value"/> to <paramref name="topic"/>. A
    /// key of no bytes is no key.
    /// </summary>
    ValueTask<PayloadProduceResult> ProduceAsync(
        string topic, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, CancellationToken cancellationToken = default);
}

/// <summary>What became of a payload: appended at <paramref name="Offset"/>, or why not.</summary>
public readonly record struct PayloadProduceResult(PayloadProduceStatus Status, int Partition, long Offset)
{
    /// <summary>Whether the record is in the log.</summary>
    public bool IsAppended => Status == PayloadProduceStatus.Appended;

    /// <summary>The refusal in words an adapter can log or answer with.</summary>
    public string Describe(string topic) => Status switch
    {
        PayloadProduceStatus.Appended => $"Appended to {topic}-{Partition} at offset {Offset}",
        PayloadProduceStatus.UnknownTopic => $"Topic not found: {topic}",
        PayloadProduceStatus.NotLeader => $"This broker does not lead {topic}-{Partition}",
        PayloadProduceStatus.InvalidRecord => $"{CompactedTopicKeys.Refusal}: {topic}",
        PayloadProduceStatus.TooLarge => $"The message is larger than the max.message.bytes of {topic}",
        _ => Status.ToString(),
    };
}

/// <summary>The outcomes of <see cref="IPayloadProducer.ProduceAsync"/>.</summary>
public enum PayloadProduceStatus
{
    /// <summary>The record is in the log.</summary>
    Appended = 0,

    /// <summary>There is no such topic, and topics are not created on first use.</summary>
    UnknownTopic = 1,

    /// <summary>Another broker leads the partition, it has no leader, or its log directory is offline.</summary>
    NotLeader = 2,

    /// <summary>The topic is compacted and the record has no key (#329).</summary>
    InvalidRecord = 3,

    /// <summary>The record is larger than the topic takes (#303).</summary>
    TooLarge = 4,
}
