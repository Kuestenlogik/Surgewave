namespace Kuestenlogik.Surgewave.Broker.ShareGroups;

/// <summary>
/// What a share group runs with where it set no config of its own (KIP-1240), and how long a member holds a record it
/// fetched: the broker's configuration (#229).
/// </summary>
public sealed record ShareGroupDefaults
{
    /// <summary>How often a record is delivered before it is archived; <c>group.share.delivery.count.limit</c>.</summary>
    public int DeliveryCountLimit { get; init; } = 5;

    /// <summary>How many records of a share partition may be locked at once; <c>group.share.partition.max.record.locks</c>.</summary>
    public int MaxRecordLocks { get; init; } = 2000;

    /// <summary>Whether a member may renew the lock on a record it holds; <c>share.renew.acknowledge.enable</c>.</summary>
    public bool RenewAcknowledgeEnable { get; init; } = true;

    /// <summary>How long a member holds a record it fetched; <c>group.share.record.lock.duration.ms</c>.</summary>
    public TimeSpan RecordLockDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Whether a group's dead letter topic is created when it is missing (#193);
    /// <c>errors.deadletterqueue.auto.create.topics.enable</c>.
    /// </summary>
    public bool DeadLetterAutoCreateTopics { get; init; }

    /// <summary>
    /// What the name of a dead letter topic begins with; empty for any name;
    /// <c>errors.deadletterqueue.topic.name.prefix</c>.
    /// </summary>
    public string DeadLetterTopicPrefix { get; init; } = "dlq.";

    /// <summary>How many partitions a dead letter topic the broker creates has; <c>num.partitions</c>.</summary>
    public int DeadLetterTopicPartitions { get; init; } = 1;

    /// <summary>How many replicas they have; <c>default.replication.factor</c>.</summary>
    public short DeadLetterTopicReplicationFactor { get; init; } = 1;

    /// <summary>The defaults of the broker's configuration.</summary>
    public static ShareGroupDefaults From(BrokerConfig config) => new()
    {
        DeliveryCountLimit = config.ShareDeliveryCountLimit,
        MaxRecordLocks = config.SharePartitionMaxRecordLocks,
        RenewAcknowledgeEnable = config.ShareRenewAcknowledgeEnable,
        RecordLockDuration = TimeSpan.FromMilliseconds(config.ShareRecordLockDurationMs),
        DeadLetterAutoCreateTopics = config.ShareDeadLetterAutoCreateTopics,
        DeadLetterTopicPrefix = config.ShareDeadLetterTopicPrefix,
        DeadLetterTopicPartitions = config.DefaultNumPartitions,
        DeadLetterTopicReplicationFactor = config.DefaultReplicationFactor,
    };
}
