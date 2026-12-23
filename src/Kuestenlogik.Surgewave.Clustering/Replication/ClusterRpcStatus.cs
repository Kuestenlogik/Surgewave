namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Neutral status codes for Surgewave inter-broker replication/metadata RPC. The numeric
/// values are PINNED to the Kafka ErrorCode members they replace — they go on the
/// inter-broker wire as raw int16 and are read back as raw shorts by the peer, so the
/// numbers are load-bearing (#59 b5). Do not renumber.
/// </summary>
public enum ClusterRpcStatus : short
{
    /// <summary>No error.</summary>
    None = 0,

    /// <summary>An error without a code of its own.</summary>
    Unknown = -1,

    /// <summary>The broker is not the leader of the partition.</summary>
    NotLeaderForPartition = 6,

    /// <summary>The controller epoch in the request is outdated.</summary>
    StaleControllerEpoch = 11,

    /// <summary>The broker does not support this version of the request.</summary>
    UnsupportedVersion = 35,

    /// <summary>The broker epoch in the request is outdated.</summary>
    StaleBrokerEpoch = 77,

    // #60: additional fencing/epoch status the native inter-broker control plane needs
    // (LeaderAndIsr / AlterPartition / registration). Values stay pinned to the matching Kafka
    // ErrorCode members so native and Kafka-wire peers interpret them identically during a
    // mixed-version rolling upgrade.
    /// <summary>The broker holds no replica of the partition.</summary>
    ReplicaNotAvailable = 9,

    /// <summary>The broker is not the controller.</summary>
    NotController = 41,

    /// <summary>The leader epoch in the request is outdated.</summary>
    FencedLeaderEpoch = 74,

    /// <summary>The broker does not know the topic id.</summary>
    UnknownTopicId = 100,

    // #60 Inc5: the native AlterPartition receive path needs to distinguish "controller doesn't
    // track this partition" from a plain failure. Pinned to Kafka ErrorCode.UnknownTopicOrPartition.
    /// <summary>The broker does not know the topic or the partition.</summary>
    UnknownTopicOrPartition = 3,

    // #60 Inc6b: the native BrokerRegistration/BrokerHeartbeat receive path. Pinned to the matching
    // Kafka ErrorCode members so native and Kafka-wire membership peers interpret them identically.
    /// <summary>The broker is not available.</summary>
    BrokerNotAvailable = 8,

    /// <summary>The caller may not perform the operation on the cluster.</summary>
    ClusterAuthorizationFailed = 31,

    // #197: a transaction marker was appended but not replicated in time. Pinned to Kafka ErrorCode.NotEnoughReplicas.
    /// <summary>Too few replicas are in sync.</summary>
    NotEnoughReplicas = 19,

    // #203: a broker registering with another cluster's id. Pinned to Kafka ErrorCode.InconsistentClusterId, which
    // Kafka's controller answers a BrokerRegistration with.
    /// <summary>The cluster id in the request is not that of the cluster.</summary>
    InconsistentClusterId = 104,

    // #297: what the controller answers an election another broker was asked for. Pinned to the matching Kafka
    // ErrorCode members, which ElectLeaders answers with.
    /// <summary>The preferred leader is not available.</summary>
    PreferredLeaderNotAvailable = 80,

    /// <summary>No replica is eligible as the leader.</summary>
    EligibleLeadersNotAvailable = 83,

    /// <summary>The partition is led by the right replica already.</summary>
    ElectionNotNeeded = 84,

    // #249: what a reassignment of a partition's replicas is refused with. Pinned to the matching Kafka ErrorCode
    // members, which AlterPartitionReassignments answers with.
    /// <summary>The request took longer than it was allowed to.</summary>
    RequestTimedOut = 7,

    /// <summary>The replica assignment is not valid.</summary>
    InvalidReplicaAssignment = 39,

    /// <summary>The partition is not being reassigned.</summary>
    NoReassignmentInProgress = 85,
}
