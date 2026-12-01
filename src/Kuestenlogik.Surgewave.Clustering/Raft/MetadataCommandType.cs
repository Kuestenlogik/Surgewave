namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Types of metadata commands that can be stored in the Raft log.
/// </summary>
public enum MetadataCommandType
{
    /// <summary>
    /// No operation - used for leader confirmation.
    /// </summary>
    Noop = 0,

    /// <summary>
    /// Register a new broker in the cluster.
    /// </summary>
    BrokerRegistered = 1,

    /// <summary>
    /// Broker has been removed from the cluster.
    /// </summary>
    BrokerRemoved = 2,

    /// <summary>
    /// Create a new topic.
    /// </summary>
    TopicCreated = 3,

    /// <summary>
    /// Delete a topic.
    /// </summary>
    TopicDeleted = 4,

    /// <summary>
    /// Assign partitions to brokers.
    /// </summary>
    PartitionAssigned = 5,

    /// <summary>
    /// Change the ISR for a partition.
    /// </summary>
    IsrChanged = 6,

    /// <summary>
    /// Change the leader for a partition.
    /// </summary>
    LeaderChanged = 7,

    /// <summary>
    /// Update topic configuration.
    /// </summary>
    ConfigChanged = 8,

    /// <summary>
    /// KIP-853 voter-set change: the payload carries the new
    /// <see cref="RaftConfiguration"/> resulting from an Add/Remove/Update
    /// voter operation. Reserved here so a future online-reconfiguration
    /// implementation can replay history through the existing Raft log
    /// machinery without a schema migration. Surgewave does not yet propose
    /// these entries — operators reconfigure the static voter set and
    /// restart; see <c>docs/raft/voter-changes.md</c>.
    /// </summary>
    VoterChange = 9,

    /// <summary>
    /// Set or remove one dynamic config of a group (#228) — Kafka's ConfigRecord of a GROUP resource — so every
    /// broker applies a share group's limits as its coordinator does.
    /// </summary>
    GroupConfigChanged = 10,

    /// <summary>
    /// The cluster's id (#203), written once by the first controller of a cluster — Kafka keeps it in the metadata
    /// log's storage too. The first such entry in the log is the cluster's id; every broker adopts it.
    /// </summary>
    ClusterIdSet = 11,

    /// <summary>
    /// More partitions for a topic (#321): its new partition count and the replicas of every new partition, in one
    /// entry, so that no broker knows the count without the assignments.
    /// </summary>
    PartitionsAdded = 12,

    /// <summary>
    /// A broker was fenced or unfenced by the controller (#320) — Kafka's BrokerRegistrationChangeRecord — so every
    /// broker, and every later controller, knows which brokers are fenced.
    /// </summary>
    BrokerFenceChanged = 13
}
