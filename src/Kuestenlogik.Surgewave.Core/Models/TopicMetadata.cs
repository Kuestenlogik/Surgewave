using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// Topic metadata
/// </summary>
public sealed record TopicMetadata
{
    /// <summary>The name of the topic.</summary>
    public required string Name { get; init; }
    /// <summary>
    /// Unique topic identifier (UUID). Assigned on topic creation.
    /// Used by Kafka protocol v10+ for topic identification instead of name.
    /// </summary>
    public required Guid TopicId { get; init; }

    /// <summary>The number of partitions.</summary>
    public required int PartitionCount { get; set; }

    /// <summary>The number of replicas of each partition.</summary>
    public required short ReplicationFactor { get; init; }

    /// <summary>The configuration set for the topic, by key.</summary>
    public required Dictionary<string, string> Config { get; init; }

    /// <summary>When the topic was created.</summary>
    public required DateTime CreatedAt { get; init; }

    /// <summary>
    /// Whether this topic is a mirror topic (replicated from a remote cluster via geo-replication).
    /// </summary>
    public bool IsMirror => SourceLinkId is not null;

    /// <summary>
    /// Whether this topic is read-only (mirror topics are read-only until promoted).
    /// </summary>
    public bool IsReadOnly => IsMirror;

    /// <summary>
    /// The cluster link ID that this mirror topic is sourced from.
    /// </summary>
    public string? SourceLinkId => Config.GetValueOrDefault(MirrorTopicConfig.Link);

    /// <summary>
    /// The name of the mirrored topic in the remote cluster, <c>null</c> for a topic that is no mirror.
    /// </summary>
    public string? SourceTopic => IsMirror ? Config.GetValueOrDefault(MirrorTopicConfig.Source, Name) : null;

    /// <summary>
    /// Cleanup policy for this topic (delete, compact, or both)
    /// Determined by config["cleanup.policy"] or defaults to Delete
    /// </summary>
    public CleanupPolicy CleanupPolicy =>
        Config.TryGetValue("cleanup.policy", out var policy)
            ? ParseCleanupPolicy(policy)
            : CleanupPolicy.Delete;

    /// <summary>
    /// Raw <c>storage.mode</c> string from config, or null if unset.
    /// The full enum-typed accessor lives in
    /// <c>Kuestenlogik.Surgewave.Storage.Disaggregated.StorageModeValidator.ResolveFromConfig</c>
    /// (kept out of Core to avoid pulling the disaggregated types into
    /// every consumer of <see cref="TopicMetadata"/>).
    /// </summary>
    public string? StorageModeRaw =>
        Config.TryGetValue("storage.mode", out var mode) ? mode : null;

    /// <summary>
    /// Whether this topic opts into one of the disaggregated storage modes
    /// (<c>disaggregated-wal</c> or <c>disaggregated-stateless</c>). Used
    /// by code that must skip the ISR replication path without taking a
    /// dependency on the Disaggregated project.
    /// </summary>
    public bool IsDisaggregated =>
        StorageModeRaw is "disaggregated-wal" or "disaggregated-stateless";

    private static CleanupPolicy ParseCleanupPolicy(string policy) =>
        policy.ToLowerInvariant() switch
        {
            "compact" => CleanupPolicy.Compact,
            "delete" => CleanupPolicy.Delete,
            "compact,delete" or "delete,compact" => CleanupPolicy.DeleteAndCompact,
            "ephemeral" => CleanupPolicy.Ephemeral,
            _ => CleanupPolicy.Delete
        };
}
