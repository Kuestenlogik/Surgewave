namespace Kuestenlogik.Surgewave.Coordination.ShareGroups;

// Protocol-neutral data-plane contracts for share groups (KIP-932): ShareFetch + ShareAcknowledge (#59).
// The fetched record bytes are carried by reference (no copy) as a byte[] to preserve zero-copy on the
// share-consume path; only the small per-range AcquiredRecords descriptors are wrapped.

/// <summary>
/// A run of acknowledge types applied to the offsets [FirstOffset, LastOffset]. Shared by ShareFetch's
/// inline acknowledgements and ShareAcknowledge. AcknowledgeType: 0=Gap,1=Accept,2=Release,3=Reject,4=Renew.
/// </summary>
public sealed record ShareAcknowledgementBatch(long FirstOffset, long LastOffset, IReadOnlyList<sbyte> AcknowledgeTypes);

/// <summary>The current leader for a partition in a share response.</summary>
public sealed record ShareLeader(int LeaderId, int LeaderEpoch);

// ── ShareFetch ──────────────────────────────────────────────────────────────

/// <summary>One partition to fetch from.</summary>
public sealed record ShareFetchPartition
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The offsets the member acknowledges with the request.</summary>
    public required IReadOnlyList<ShareAcknowledgementBatch> AcknowledgementBatches { get; init; }
}

/// <summary>One topic to fetch from.</summary>
public sealed record ShareFetchTopic
{
    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<ShareFetchPartition> Partitions { get; init; }
}

/// <summary>A fetch of a member of a share group.</summary>
public sealed record ShareFetchCommand
{
    /// <summary>The id of the group.</summary>
    public required string? GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string? MemberId { get; init; }

    /// <summary>
    /// The most records the fetch brings, over all its partitions; 0 brings none and only applies the acknowledgements.
    /// </summary>
    public required int MaxRecords { get; init; }

    /// <summary>
    /// How long a fetch with nothing to deliver waits for records, in milliseconds (#231): until a record arrives in a
    /// partition it serves, one goes back to the group, or a member's lock runs out. 0 answers at once.
    /// </summary>
    public int MaxWaitMs { get; init; }

    /// <summary>
    /// How many bytes of batches a fetch waits for, up to <see cref="MaxWaitMs"/> (#232): 1 waits for the first record, 0
    /// answers at once. At the deadline the member gets what is there.
    /// </summary>
    public int MinBytes { get; init; } = 1;

    /// <summary>
    /// The topics to fetch — with a share session, those that join it; without one, all of them — and the
    /// acknowledgements to apply.
    /// </summary>
    public required IReadOnlyList<ShareFetchTopic> Topics { get; init; }

    /// <summary>
    /// The member's share session epoch (KIP-932): 0 opens a session, -1 closes it, any other continues it; null for a
    /// request without a session, which fetches the topics it names (#228).
    /// </summary>
    public int? ShareSessionEpoch { get; init; }

    /// <summary>The partitions that leave the share session.</summary>
    public IReadOnlyList<ShareFetchTopic> ForgottenTopics { get; init; } = [];
}

/// <summary>A contiguous run of acquired records (same delivery count) delivered to the member.</summary>
public sealed record ShareAcquiredRecords(long FirstOffset, long LastOffset, short DeliveryCount);

/// <summary>What was fetched from one partition.</summary>
public sealed record ShareFetchPartitionResult
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>The outcome of the acknowledgements in the request.</summary>
    public required ShareGroupErrorStatus AcknowledgeStatus { get; init; }

    /// <summary>The leader of the partition, for a member that has asked the wrong broker.</summary>
    public required ShareLeader CurrentLeader { get; init; }
    /// <summary>Concatenated record bytes (by reference, zero-copy); null when nothing was acquired.</summary>
    public byte[]? Records { get; init; }

    /// <summary>The offsets the member now holds, and how often each was delivered.</summary>
    public required IReadOnlyList<ShareAcquiredRecords> AcquiredRecords { get; init; }
}

/// <summary>What was fetched from one topic.</summary>
public sealed record ShareFetchTopicResult(Guid TopicId, IReadOnlyList<ShareFetchPartitionResult> Partitions);

/// <summary>What was fetched.</summary>
public sealed record ShareFetchResult(IReadOnlyList<ShareFetchTopicResult> Responses)
{
    /// <summary>Why the whole request was refused — its share session — or None.</summary>
    public ShareGroupErrorStatus Status { get; init; }
}

// ── ShareAcknowledge ────────────────────────────────────────────────────────

/// <summary>The acknowledgements for one partition.</summary>
public sealed record ShareAcknowledgePartition
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The offsets the member acknowledges with the request.</summary>
    public required IReadOnlyList<ShareAcknowledgementBatch> AcknowledgementBatches { get; init; }
}

/// <summary>The acknowledgements for one topic.</summary>
public sealed record ShareAcknowledgeTopic
{
    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<ShareAcknowledgePartition> Partitions { get; init; }
}

/// <summary>The acknowledgements of a member of a share group.</summary>
public sealed record ShareAcknowledgeCommand
{
    /// <summary>The id of the group.</summary>
    public required string? GroupId { get; init; }

    /// <summary>The member acknowledging: only the records it holds can be acknowledged (#228).</summary>
    public string? MemberId { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<ShareAcknowledgeTopic> Topics { get; init; }

    /// <summary>The member's share session epoch: -1 closes the session, any other but 0 continues it; null for none.</summary>
    public int? ShareSessionEpoch { get; init; }
}

/// <summary>The outcome of the acknowledgements for one partition.</summary>
public sealed record ShareAcknowledgePartitionResult
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>The leader of the partition, for a member that has asked the wrong broker.</summary>
    public required ShareLeader CurrentLeader { get; init; }
}

/// <summary>The outcome of the acknowledgements for one topic.</summary>
public sealed record ShareAcknowledgeTopicResult(Guid TopicId, IReadOnlyList<ShareAcknowledgePartitionResult> Partitions);

/// <summary>The outcome of the acknowledgements.</summary>
public sealed record ShareAcknowledgeResult(IReadOnlyList<ShareAcknowledgeTopicResult> Responses)
{
    /// <summary>Why the whole request was refused — its share session — or None.</summary>
    public ShareGroupErrorStatus Status { get; init; }
}
