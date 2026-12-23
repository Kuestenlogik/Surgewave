namespace Kuestenlogik.Surgewave.Coordination.Consumer;

// Protocol-neutral offset contracts (OffsetCommit / OffsetFetch / OffsetDelete), #59.
//
// The Kafka wire shapes differ by version — OffsetFetch is single-group below v8 and a
// group batch from v8, and topic identity is a name below v10 and a Guid topic id from v10.
// Those differences are wire concerns owned by the adapter, which lowers every request into
// the uniform group-list shape below (a single-group request becomes a one-element list) and
// re-encodes the result into the version-appropriate envelope. The coordinator keeps the
// topic-id <-> name resolution (it owns the topic registry) and reports the resolution flag
// via <c>UseTopicId</c> rather than an api version.

// ── OffsetCommit ────────────────────────────────────────────────────────────

/// <summary>A single (partition, offset) to commit. Metadata/leader-epoch are not persisted.</summary>
public sealed record OffsetCommitPartition(int PartitionIndex, long CommittedOffset);

/// <summary>A topic's partitions to commit. Exactly one of name / id is populated per <c>UseTopicId</c>.</summary>
public sealed record OffsetCommitTopic
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The id of the topic, or empty if the topic is named.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<OffsetCommitPartition> Partitions { get; init; }
}

/// <summary>Neutral OffsetCommit request. Member/epoch feed the KIP-848 v2 fall-through fence.</summary>
public sealed record OffsetCommitCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string? MemberId { get; init; }

    /// <summary>
    /// The generation of the group in the classic protocol, the epoch of the member in the newer one.
    /// </summary>
    public required int GenerationIdOrMemberEpoch { get; init; }

    /// <summary>Whether topics are named by their id instead of their name.</summary>
    public required bool UseTopicId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<OffsetCommitTopic> Topics { get; init; }
}

/// <summary>The outcome of committing the offset of one partition.</summary>
public sealed record OffsetCommitPartitionResult(int PartitionIndex, ConsumerGroupErrorStatus Status);

/// <summary>The outcome of committing the offsets of one topic.</summary>
public sealed record OffsetCommitTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<OffsetCommitPartitionResult> Partitions { get; init; }
}

/// <summary>The outcome of a commit.</summary>
public sealed record OffsetCommitResult(IReadOnlyList<OffsetCommitTopicResult> Topics);

// ── OffsetFetch ─────────────────────────────────────────────────────────────

/// <summary>A topic + partition selector to fetch offsets for. One of name / id per <c>UseTopicId</c>.</summary>
public sealed record OffsetFetchTopicRequest
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions whose offsets are asked for.</summary>
    public required IReadOnlyList<int> PartitionIndexes { get; init; }
}

/// <summary>A group's topic selectors within an OffsetFetch request.</summary>
public sealed record OffsetFetchGroupRequest
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics to fetch; null fetches every offset the group has committed, as Kafka's null topics do.</summary>
    public required IReadOnlyList<OffsetFetchTopicRequest>? Topics { get; init; }
}

/// <summary>
/// Neutral OffsetFetch request. Always a list of groups: the single-group (pre-v8) wire
/// shape is lowered to a one-element list by the adapter.
/// </summary>
public sealed record OffsetFetchCommand
{
    /// <summary>Whether topics are named by their id instead of their name.</summary>
    public required bool UseTopicId { get; init; }

    /// <summary>
    /// Refuse a partition with an offset pending in a transaction, rather than answer the one before it (KIP-447).
    /// </summary>
    public bool RequireStable { get; init; }

    /// <summary>The groups whose offsets are asked for.</summary>
    public required IReadOnlyList<OffsetFetchGroupRequest> Groups { get; init; }
}

/// <summary>The committed offset of one partition, or -1 if there is none.</summary>
public sealed record OffsetFetchPartitionResult(int PartitionIndex, long CommittedOffset, ConsumerGroupErrorStatus Status);

/// <summary>The committed offsets of one topic.</summary>
public sealed record OffsetFetchTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<OffsetFetchPartitionResult> Partitions { get; init; }
}

/// <summary>The committed offsets of one group.</summary>
public sealed record OffsetFetchGroupResult
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<OffsetFetchTopicResult> Topics { get; init; }

    /// <summary>Why the group has no offsets to give, such as a coordinator still loading it (#205).</summary>
    public ConsumerGroupErrorStatus Status { get; init; } = ConsumerGroupErrorStatus.None;
}

/// <summary>The committed offsets that were asked for.</summary>
public sealed record OffsetFetchResult(IReadOnlyList<OffsetFetchGroupResult> Groups);

// ── OffsetDelete (KIP-496) ──────────────────────────────────────────────────

/// <summary>A topic + partitions whose committed offsets should be deleted (by name).</summary>
public sealed record OffsetDeleteTopic
{
    /// <summary>The name of the topic.</summary>
    public required string Name { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<int> Partitions { get; init; }
}

/// <summary>Deletes the committed offsets of a group for the given partitions.</summary>
public sealed record OffsetDeleteCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<OffsetDeleteTopic> Topics { get; init; }
}

/// <summary>The outcome of deleting the offset of one partition.</summary>
public sealed record OffsetDeletePartitionResult(int PartitionIndex, ConsumerGroupErrorStatus Status);

/// <summary>The outcome of deleting the offsets of one topic.</summary>
public sealed record OffsetDeleteTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string Name { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<OffsetDeletePartitionResult> Partitions { get; init; }
}

/// <summary>The outcome of deleting offsets.</summary>
public sealed record OffsetDeleteResult(IReadOnlyList<OffsetDeleteTopicResult> Topics);
