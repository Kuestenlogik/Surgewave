namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Neutral status codes for Surgewave inter-broker replication/metadata RPC. The numeric
/// values are PINNED to the Kafka ErrorCode members they replace — they go on the
/// inter-broker wire as raw int16 and are read back as raw shorts by the peer, so the
/// numbers are load-bearing (#59 b5). Do not renumber.
/// </summary>
public enum ClusterRpcStatus : short
{
    None = 0,
    Unknown = -1,
    NotLeaderForPartition = 6,
    StaleControllerEpoch = 11,
    UnsupportedVersion = 35,
    StaleBrokerEpoch = 77,

    // #60: additional fencing/epoch status the native inter-broker control plane needs
    // (LeaderAndIsr / AlterPartition / registration). Values stay pinned to the matching Kafka
    // ErrorCode members so native and Kafka-wire peers interpret them identically during a
    // mixed-version rolling upgrade.
    ReplicaNotAvailable = 9,
    NotController = 41,
    FencedLeaderEpoch = 74,
    UnknownTopicId = 100,

    // #60 Inc5: the native AlterPartition receive path needs to distinguish "controller doesn't
    // track this partition" from a plain failure. Pinned to Kafka ErrorCode.UnknownTopicOrPartition.
    UnknownTopicOrPartition = 3,

    // #60 Inc6b: the native BrokerRegistration/BrokerHeartbeat receive path. Pinned to the matching
    // Kafka ErrorCode members so native and Kafka-wire membership peers interpret them identically.
    BrokerNotAvailable = 8,
    ClusterAuthorizationFailed = 31,

    // #197: a transaction marker was appended but not replicated in time. Pinned to Kafka ErrorCode.NotEnoughReplicas.
    NotEnoughReplicas = 19,

    // #203: a broker registering with another cluster's id. Pinned to Kafka ErrorCode.InconsistentClusterId, which
    // Kafka's controller answers a BrokerRegistration with.
    InconsistentClusterId = 104,

    // #297: what the controller answers an election another broker was asked for. Pinned to the matching Kafka
    // ErrorCode members, which ElectLeaders answers with.
    PreferredLeaderNotAvailable = 80,
    EligibleLeadersNotAvailable = 83,
    ElectionNotNeeded = 84,

    // #249: what a reassignment of a partition's replicas is refused with. Pinned to the matching Kafka ErrorCode
    // members, which AlterPartitionReassignments answers with.
    RequestTimedOut = 7,
    InvalidReplicaAssignment = 39,
    NoReassignmentInProgress = 85,
}
