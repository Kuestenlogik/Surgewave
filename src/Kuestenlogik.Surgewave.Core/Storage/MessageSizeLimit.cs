using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// How large what a client produces may be: the topic's <c>max.message.bytes</c>, or the broker's default (#303).
/// </summary>
/// <remarks>
/// A Kafka client's batch is held against it as it arrives, compressed or not, as Kafka does. Where the broker writes
/// the batch — the native protocol, gRPC, REST, GraphQL, the adapters — each record is: how many of them the client put
/// into one request says nothing of their size, and a client cannot split what it did not batch.
/// </remarks>
public static class MessageSizeLimit
{
    /// <summary>The broker's default where it is not configured: Kafka's.</summary>
    public const int Default = 1048588;

    /// <summary>The size a record of <paramref name="payloadBytes"/> has as a batch of its own.</summary>
    public static long SizeOf(long payloadBytes) => KafkaConstants.RecordBatch.HeaderSize + payloadBytes;

    /// <summary>Why something of <paramref name="size"/> bytes is refused.</summary>
    public static string Refusal(string topic, long size, long limit)
        => $"The message is {size} bytes when it is written, which is more than the max.message.bytes of {topic}, {limit}";
}
