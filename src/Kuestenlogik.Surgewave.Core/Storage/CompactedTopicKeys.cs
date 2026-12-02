using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// A record of a compacted topic has a key: what a produce path that builds the record batch in the broker asks
/// before it builds one (#329).
/// </summary>
/// <remarks>
/// Compaction keeps the last record of each key, and has no place for a record without one. The Kafka produce path
/// reads that off the batch a client wrote (<see cref="ProducedBatchValidator"/>, #323). The native protocol, gRPC,
/// REST, GraphQL and the cross-topic transactions are handed keys and values and write the batch themselves, so they
/// ask here, before the batch exists. A key of no bytes is no key on these paths: the serializer writes it as a
/// null key.
/// </remarks>
public static class CompactedTopicKeys
{
    /// <summary>Why a record without a key is refused, in Kafka's words.</summary>
    public const string Refusal = "Compacted topic cannot accept message without key";

    /// <summary>Whether the records of <paramref name="topic"/> need a key.</summary>
    public static bool AreRequiredBy(TopicMetadata? topic) =>
        topic?.CleanupPolicy.HasFlag(CleanupPolicy.Compact) == true;

    /// <summary>Whether a record with <paramref name="key"/> is refused on <paramref name="topic"/>.</summary>
    public static bool Refuses(TopicMetadata? topic, ReadOnlyMemory<byte> key) =>
        key.IsEmpty && AreRequiredBy(topic);
}
