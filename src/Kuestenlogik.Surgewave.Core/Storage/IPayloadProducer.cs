namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The produce path of whoever is handed a payload and not a record batch: MQTT, AMQP and WebSocket (#333), gRPC,
/// REST and GraphQL (#335).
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
    /// Appends <paramref name="record"/> to its topic: on this broker where it leads the partition, on the broker that
    /// does otherwise.
    /// </summary>
    ValueTask<PayloadProduceResult> ProduceAsync(PayloadRecord record, CancellationToken cancellationToken = default);
}

/// <summary>A record as a client of a payload protocol gives it.</summary>
public readonly record struct PayloadRecord
{
    /// <summary>The topic to append to.</summary>
    public required string Topic { get; init; }

    /// <summary>
    /// The partition, where the client chose one. Otherwise the key chooses it, as a Kafka producer's would
    /// (<see cref="Util.KeyPartition"/>), and a record without a key goes to partition 0: the order a client is
    /// promised is that of the records of a key, and of the records without one.
    /// </summary>
    public int? Partition { get; init; }

    /// <summary>The key; one of no bytes is none.</summary>
    public ReadOnlyMemory<byte> Key { get; init; }

    /// <summary>The value.</summary>
    public required ReadOnlyMemory<byte> Value { get; init; }

    /// <summary>The headers, as <see cref="RecordHeaders.Encode"/> writes them.</summary>
    public ReadOnlyMemory<byte> Headers { get; init; }

    /// <summary>The client's timestamp in milliseconds since the epoch; absent, the time of the append.</summary>
    public long? Timestamp { get; init; }
}

/// <summary>What became of a payload: appended at <paramref name="Offset"/>, or why not.</summary>
public readonly record struct PayloadProduceResult(PayloadProduceStatus Status, int Partition, long Offset)
{
    /// <summary>The record's timestamp in milliseconds since the epoch, when it was appended.</summary>
    public long Timestamp { get; init; }

    /// <summary>Whether the record is in the log.</summary>
    public bool IsAppended => Status == PayloadProduceStatus.Appended;

    /// <summary>The refusal in words an adapter can log or answer with.</summary>
    public string Describe(string topic) => Status switch
    {
        PayloadProduceStatus.Appended => $"Appended to {topic}-{Partition} at offset {Offset}",
        PayloadProduceStatus.UnknownTopic => $"Topic not found: {topic}",
        PayloadProduceStatus.UnknownPartition => $"Partition not found: {topic}-{Partition}",
        PayloadProduceStatus.NotLeader => $"This broker does not lead {topic}-{Partition}, and its leader did not take the record",
        PayloadProduceStatus.InvalidRecord => $"{CompactedTopicKeys.Refusal}: {topic}",
        PayloadProduceStatus.TooLarge => $"The message is larger than the max.message.bytes of {topic}",
        PayloadProduceStatus.ReadOnlyTopic => Models.TopicReadOnlyException.RefusalFor(topic),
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

    /// <summary>
    /// The partition has no leader, or another broker that could not be handed the record, or its log directory is
    /// offline. Asking again may be answered otherwise.
    /// </summary>
    NotLeader = 2,

    /// <summary>The topic is compacted and the record has no key (#329).</summary>
    InvalidRecord = 3,

    /// <summary>The record is larger than the topic takes (#303).</summary>
    TooLarge = 4,

    /// <summary>The client chose a partition the topic does not have.</summary>
    UnknownPartition = 5,

    /// <summary>The topic is a mirror, which only its cluster link writes to (#7).</summary>
    ReadOnlyTopic = 6,
}
