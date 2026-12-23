namespace Kuestenlogik.Surgewave.Coordination.Transactions;

// Protocol-neutral command/result contracts for the transaction-coordinator wire APIs (#59).
// The Kafka DTO conversion + wire envelope (CorrelationId/ApiVersion/ThrottleTimeMs) live in
// the TransactionApiHandler adapter; the coordinator keeps its topic-id <-> name resolution.

// ── InitProducerId ──────────────────────────────────────────────────────────

/// <summary>Asks for a producer id and epoch.</summary>
public sealed record InitProducerIdCommand
{
    /// <summary>The transactional id of the producer.</summary>
    public required string? TransactionalId { get; init; }

    /// <summary>After how long the coordinator aborts an open transaction, in milliseconds.</summary>
    public required int TransactionTimeoutMs { get; init; }

    /// <summary>The id the producer has already, or -1.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch the producer has already, or -1.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The producer asks for two-phase commit (KIP-939), which this coordinator does not offer.</summary>
    public bool Enable2Pc { get; init; }

    /// <summary>The producer asks to keep a prepared transaction across the init (KIP-939).</summary>
    public bool KeepPreparedTxn { get; init; }
}

/// <summary>The id and epoch of the producer.</summary>
public sealed record InitProducerIdResult(TxnErrorStatus Status, long ProducerId, short ProducerEpoch);

// ── AddPartitionsToTxn ──────────────────────────────────────────────────────

/// <summary>The partitions of one topic that join a transaction.</summary>
public sealed record AddPartitionsTopic(string Topic, IReadOnlyList<int> Partitions);

/// <summary>Adds partitions to a transaction.</summary>
public sealed record AddPartitionsToTxnCommand
{
    /// <summary>The transactional id of the producer.</summary>
    public required string? TransactionalId { get; init; }

    /// <summary>The id of the producer.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<AddPartitionsTopic> Topics { get; init; }
}

/// <summary>The outcome for one partition.</summary>
public sealed record TxnPartitionStatus(int Partition, TxnErrorStatus Status);

/// <summary>The outcome for one topic.</summary>
public sealed record AddPartitionsTopicResult(string Topic, IReadOnlyList<TxnPartitionStatus> Partitions);

/// <summary>The outcome of adding partitions.</summary>
public sealed record AddPartitionsToTxnResult(IReadOnlyList<AddPartitionsTopicResult> Topics);

// ── AddOffsetsToTxn ─────────────────────────────────────────────────────────

/// <summary>Adds the offsets of a group to a transaction.</summary>
public sealed record AddOffsetsToTxnCommand
{
    /// <summary>The transactional id of the producer.</summary>
    public required string? TransactionalId { get; init; }

    /// <summary>The id of the producer.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }
}

/// <summary>The outcome of adding a group.</summary>
public sealed record AddOffsetsToTxnResult(TxnErrorStatus Status);

// ── TxnOffsetCommit ─────────────────────────────────────────────────────────

/// <summary>A (partition, offset, metadata) tuple to stage for a transactional commit.</summary>
public sealed record TxnOffsetCommitPartition(int Partition, long CommittedOffset, string? Metadata);

/// <summary>
/// A topic within a TxnOffsetCommit. Exactly one of <see cref="Name"/> / <see cref="TopicId"/>
/// is populated on the wire (KIP-1319 v6 sends only the id); the coordinator resolves the pair.
/// </summary>
public sealed record TxnOffsetCommitTopic
{
    /// <summary>The name of the topic, or <c>null</c> if it is given by its id.</summary>
    public required string? Name { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<TxnOffsetCommitPartition> Partitions { get; init; }
}

/// <summary>Stores offsets as part of a transaction.</summary>
public sealed record TxnOffsetCommitCommand
{
    /// <summary>The transactional id of the producer.</summary>
    public required string? TransactionalId { get; init; }

    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the producer.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The topics, each with its partitions.</summary>
    public required IReadOnlyList<TxnOffsetCommitTopic> Topics { get; init; }

    /// <summary>
    /// The client's transaction protocol; Kafka's TxnOffsetCommit v5+ means <see cref="TransactionVersion.Tv2"/>,
    /// which adds the group to the transaction itself instead of requiring AddOffsetsToTxn first.
    /// </summary>
    public TransactionVersion TransactionVersion { get; init; } = TransactionVersion.Tv0;
}

/// <summary>The outcome for one partition.</summary>
public sealed record TxnOffsetCommitPartitionResult(int Partition, TxnErrorStatus Status);

/// <summary>The outcome for one topic.</summary>
public sealed record TxnOffsetCommitTopicResult
{
    /// <summary>The name of the topic, or <c>null</c> if it is given by its id.</summary>
    public required string? Name { get; init; }

    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<TxnOffsetCommitPartitionResult> Partitions { get; init; }
}

/// <summary>The outcome of storing the offsets.</summary>
public sealed record TxnOffsetCommitResult(IReadOnlyList<TxnOffsetCommitTopicResult> Topics);

// ── EndTxn ──────────────────────────────────────────────────────────────────

/// <summary>Ends a transaction.</summary>
public sealed record EndTxnCommand
{
    /// <summary>The transactional id of the producer.</summary>
    public required string? TransactionalId { get; init; }

    /// <summary>The id of the producer.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>Whether the transaction is committed; otherwise it is aborted.</summary>
    public required bool Committed { get; init; }

    /// <summary>The client's transaction protocol; Kafka's EndTxn v5+ means <see cref="TransactionVersion.Tv2"/>.</summary>
    public TransactionVersion TransactionVersion { get; init; } = TransactionVersion.Tv0;
}

/// <summary>
/// The outcome of EndTxn. Under <see cref="TransactionVersion.Tv2"/> it carries the producer id and epoch
/// the client continues with (the epoch is bumped on every EndTxn, the id rotated when the epoch is
/// exhausted); -1 on an error.
/// </summary>
public sealed record EndTxnResult(TxnErrorStatus Status, long ProducerId = -1, short ProducerEpoch = -1);

// ── DescribeProducers (KIP-664) ─────────────────────────────────────────────

/// <summary>The partitions of one topic whose producers are asked for.</summary>
public sealed record DescribeProducersTopic(string Name, IReadOnlyList<int> PartitionIndexes);

/// <summary>Asks for the producers of the given partitions.</summary>
public sealed record DescribeProducersCommand(IReadOnlyList<DescribeProducersTopic> Topics);

/// <summary>A producer that has written to a partition.</summary>
public sealed record TxnProducerState
{
    /// <summary>The id of the producer.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The last sequence number the producer has written.</summary>
    public required int LastSequence { get; init; }

    /// <summary>When the producer last wrote, in milliseconds since the epoch.</summary>
    public required long LastTimestamp { get; init; }

    /// <summary>The epoch of the coordinator that wrote the last marker, or -1.</summary>
    public required int CoordinatorEpoch { get; init; }

    /// <summary>The offset the open transaction of the producer begins at, or -1.</summary>
    public required long CurrentTxnStartOffset { get; init; }
}

/// <summary>The producers of one partition.</summary>
public sealed record DescribeProducersPartitionResult
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The outcome.</summary>
    public required TxnErrorStatus Status { get; init; }

    /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
    public required string? ErrorMessage { get; init; }

    /// <summary>The producers of the partition.</summary>
    public required IReadOnlyList<TxnProducerState> ActiveProducers { get; init; }
}

/// <summary>The producers of one topic.</summary>
public sealed record DescribeProducersTopicResult(string Name, IReadOnlyList<DescribeProducersPartitionResult> Partitions);

/// <summary>The producers of the partitions that were asked for.</summary>
public sealed record DescribeProducersResult(IReadOnlyList<DescribeProducersTopicResult> Topics);
