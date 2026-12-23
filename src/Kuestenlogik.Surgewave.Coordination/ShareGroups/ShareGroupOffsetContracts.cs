namespace Kuestenlogik.Surgewave.Coordination.ShareGroups;

// Protocol-neutral share-group offset admin contracts (KIP-932):
// DescribeShareGroupOffsets / AlterShareGroupOffsets / DeleteShareGroupOffsets (#59).

// ── DescribeShareGroupOffsets ───────────────────────────────────────────────

/// <summary>A requested topic + partitions to describe offsets for.</summary>
public sealed record DescribeShareOffsetsTopic
{
    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<int> Partitions { get; init; }
}

/// <summary>A group's describe-offsets request; null <see cref="Topics"/> means "all subscribed topics".</summary>
public sealed record DescribeShareOffsetsGroup
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics that are asked for, or <c>null</c> for all.</summary>
    public IReadOnlyList<DescribeShareOffsetsTopic>? Topics { get; init; }
}

/// <summary>Asks where share groups stand in their partitions.</summary>
public sealed record DescribeShareOffsetsCommand(IReadOnlyList<DescribeShareOffsetsGroup> Groups);

/// <summary>Where a share group stands in one partition.</summary>
public sealed record DescribeShareOffsetsPartitionResult
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The first offset that is not done yet.</summary>
    public required long StartOffset { get; init; }

    /// <summary>The leader epoch of the partition.</summary>
    public required int LeaderEpoch { get; init; }

    /// <summary>The records the group has not finished, or -1 if that is not known.</summary>
    public required long Lag { get; init; }

    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }
}

/// <summary>Where a share group stands in one topic.</summary>
public sealed record DescribeShareOffsetsTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<DescribeShareOffsetsPartitionResult> Partitions { get; init; }
}

/// <summary>Where one share group stands.</summary>
public sealed record DescribeShareOffsetsGroupResult
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<DescribeShareOffsetsTopicResult> Topics { get; init; }

    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
    public string? ErrorMessage { get; init; }
}

/// <summary>Where the share groups stand.</summary>
public sealed record DescribeShareOffsetsResult(IReadOnlyList<DescribeShareOffsetsGroupResult> Groups);

// ── AlterShareGroupOffsets ──────────────────────────────────────────────────

/// <summary>The offset one partition is set to.</summary>
public sealed record AlterShareOffsetsPartition(int PartitionIndex, long StartOffset);

/// <summary>The offsets of one topic.</summary>
public sealed record AlterShareOffsetsTopic
{
    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<AlterShareOffsetsPartition> Partitions { get; init; }
}

/// <summary>Sets where a share group goes on.</summary>
public sealed record AlterShareOffsetsCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<AlterShareOffsetsTopic> Topics { get; init; }
}

/// <summary>The outcome for one partition.</summary>
public sealed record AlterShareOffsetsPartitionResult(int PartitionIndex, ShareGroupErrorStatus Status);

/// <summary>The outcome for one topic.</summary>
public sealed record AlterShareOffsetsTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<AlterShareOffsetsPartitionResult> Partitions { get; init; }
}

/// <summary>The outcome of setting the offsets.</summary>
public sealed record AlterShareOffsetsResult
{
    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
    public string? ErrorMessage { get; init; }

    /// <summary>The outcome of each topic.</summary>
    public required IReadOnlyList<AlterShareOffsetsTopicResult> Responses { get; init; }
}

// ── DeleteShareGroupOffsets ─────────────────────────────────────────────────

/// <summary>A topic whose stored state is deleted.</summary>
public sealed record DeleteShareOffsetsTopic(string TopicName);

/// <summary>Deletes what a share group has stored about the given topics.</summary>
public sealed record DeleteShareOffsetsCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<DeleteShareOffsetsTopic> Topics { get; init; }
}

/// <summary>The outcome for one topic.</summary>
public sealed record DeleteShareOffsetsTopicResult
{
    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }
}

/// <summary>The outcome of the deletion.</summary>
public sealed record DeleteShareOffsetsResult
{
    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
    public string? ErrorMessage { get; init; }

    /// <summary>The outcome of each topic.</summary>
    public required IReadOnlyList<DeleteShareOffsetsTopicResult> Responses { get; init; }
}
