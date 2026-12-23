using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Clustering;

/// <summary>
/// Configuration for clustering features - extracted from BrokerConfig for clean separation.
/// This allows the Clustering project to be independent of the Broker project.
/// </summary>
public sealed class ClusteringConfig : IValidatableConfig
{
    // Identity
    /// <summary>The id of this broker, unique in the cluster.</summary>
    [Range(0, int.MaxValue)]
    public int BrokerId { get; set; } = 0;

    /// <summary>The host other brokers reach this one at.</summary>
    [Required]
    [MinLength(1)]
    public string Host { get; set; } = "localhost";

    /// <summary>The port clients connect to.</summary>
    [Range(1, 65535)]
    public int Port { get; set; } = 9092;

    /// <summary>
    /// The further client listeners of this broker with the addresses it advertises for them (#273), which it
    /// registers with after its own.
    /// </summary>
    public IReadOnlyList<ListenerSpec> ClientListeners { get; set; } = [];

    /// <summary>The rack the broker stands in, or <c>null</c>.</summary>
    public string? Rack { get; set; }

    /// <summary>The id of the cluster, or <c>null</c> to have one made.</summary>
    public string? ClusterId { get; set; }

    /// <summary>The directory for the logs and the metadata of the cluster.</summary>
    [Required]
    [MinLength(1)]
    public string DataDirectory { get; set; } = "./data";

    // Cluster settings
    /// <summary>The nodes of the cluster, separated by commas. Empty for a lone broker.</summary>
    public string ClusterNodes { get; set; } = "";

    /// <summary>The port other brokers replicate from.</summary>
    [Range(1, 65535)]
    public int ReplicationPort { get; set; } = 9093;

    /// <summary>
    /// The address the replication listener binds: an IP address. Unset, it binds every IPv4 interface, as the
    /// other brokers of a cluster reach it on <see cref="Host"/> whatever interface that is. A broker whose peers
    /// are all on its own host names loopback here and is then not reachable from outside the host.
    /// </summary>
    public string? ReplicationBindAddress { get; set; }

    /// <summary>
    /// The endpoint the replication listener binds: <see cref="ReplicationBindAddress"/> where one is set, every
    /// IPv4 interface otherwise, on <see cref="ReplicationPort"/>.
    /// </summary>
    internal System.Net.IPEndPoint ReplicationListenEndPoint() =>
        new(string.IsNullOrEmpty(ReplicationBindAddress)
            ? System.Net.IPAddress.Any
            : System.Net.IPAddress.Parse(ReplicationBindAddress), ReplicationPort);

    /// <summary>
    /// Transport to use for broker-to-broker traffic (Raft RPC, partition
    /// replication, geo-replication). Allowed values: "tcp", "quic".
    /// Default: "tcp". QUIC requires msquic on all brokers in the cluster.
    /// </summary>
    [RegularExpression("^(tcp|quic)$",
        ErrorMessage = "InterBrokerTransport must be 'tcp' or 'quic'.")]
    public string InterBrokerTransport { get; set; } = "tcp";

    /// <summary>
    /// Path to this broker's PKCS#12 (.pfx) certificate used for QUIC inter-broker
    /// mTLS. The certificate must be signed by the CA at
    /// <see cref="InterBrokerCaCertificatePath"/>. When both are set, QUIC peer
    /// connections enforce mutual authentication. When empty, Surgewave falls back to
    /// a self-signed dev certificate (only safe in development).
    /// </summary>
    public string InterBrokerCertificatePath { get; set; } = "";

    /// <summary>
    /// Password for the PKCS#12 certificate at <see cref="InterBrokerCertificatePath"/>.
    /// </summary>
    public string InterBrokerCertificatePassword { get; set; } = "";

    /// <summary>
    /// Path to the shared cluster CA certificate (.cer/.crt/.pem). Every broker
    /// in the cluster must trust the same CA, and their individual broker certs
    /// must be signed by it. Set this together with
    /// <see cref="InterBrokerCertificatePath"/> to enable production mTLS.
    /// </summary>
    public string InterBrokerCaCertificatePath { get; set; } = "";

    /// <summary>How many replicas have to be in sync for a write with <c>acks=all</c>.</summary>
    [Range(1, int.MaxValue)]
    public int MinInSyncReplicas { get; set; } = 1;

    /// <summary>
    /// How long a leader holds the fetch of a follower it has nothing new for, in milliseconds: Kafka's
    /// <c>replica.fetch.wait.max.ms</c>. A record that is appended ends the wait. A follower is heard of once per
    /// fetch, and one that is silent for ten seconds leaves the in-sync replicas, hence the limit.
    /// </summary>
    [Range(10, 5_000)]
    public int ReplicaFetchWaitMaxMs { get; set; } = 500;

    /// <summary>The most bytes a follower fetches of a partition at a time: Kafka's <c>replica.fetch.max.bytes</c>.</summary>
    [Range(1, int.MaxValue)]
    public int ReplicaFetchMaxBytes { get; set; } = 1024 * 1024;

    // Controller settings
    /// <summary>Whether leadership is moved back to the preferred replicas on its own.</summary>
    public bool AllowAutoLeaderRebalance { get; set; } = true;

    /// <summary>How often the leader imbalance is checked, in seconds.</summary>
    [Range(1, int.MaxValue)]
    public int LeaderImbalanceCheckIntervalSeconds { get; set; } = 300;

    /// <summary>How often a controlled shutdown is tried again.</summary>
    [Range(0, int.MaxValue)]
    public int ControlledShutdownMaxRetries { get; set; } = 3;

    // Heartbeat settings
    /// <summary>How often a heartbeat is sent, in milliseconds.</summary>
    [Range(1, int.MaxValue)]
    public int HeartbeatIntervalMs { get; set; } = 3000;

    /// <summary>How long a heartbeat may stay away, in milliseconds.</summary>
    [Range(1, int.MaxValue)]
    public int HeartbeatTimeoutMs { get; set; } = 10000;

    /// <summary>How many heartbeats may fail before a broker counts as gone.</summary>
    [Range(1, int.MaxValue)]
    public int MaxHeartbeatFailures { get; set; } = 3;

    /// <summary>
    /// How long a registered broker may go without a native heartbeat before the
    /// controller fences it (#123).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Deliberately NOT <see cref="HeartbeatTimeoutMs"/>, which belongs to the TCP
    /// failure detector and is 10 s. The native lifecycle loop is serial — one RPC,
    /// then the delay — over a client whose request timeout is 10 s, so at the default
    /// 3 s interval a slow controller produces an effective interval of 13 s. A 10 s
    /// session timeout would expire a broker that was heartbeating perfectly well.
    /// </para>
    /// <para>
    /// The floor is therefore interval + request timeout, enforced in
    /// <see cref="Validate"/> rather than left as a comment: this is the kind of
    /// setting whose wrong value looks like a cluster problem, not a config problem.
    /// The default leaves a margin above the floor for one missed heartbeat.
    /// </para>
    /// </remarks>
    [Range(1, int.MaxValue)]
    public int NativeSessionTimeoutMs { get; set; } = 20000;

    /// <summary>
    /// Shortest time a fenced broker stays fenced before a good heartbeat can unfence it
    /// (#161).
    /// </summary>
    /// <remarks>
    /// A fenced broker is left out of metadata pushes, so every crossing of the fence line
    /// costs a push to every peer. Without a floor, a broker on a marginal link expires,
    /// gets fenced, heartbeats once, unfences, and repeats — one full push per crossing.
    /// <para>
    /// The default is two heartbeat intervals: long enough that unfencing means the broker
    /// was steadily present rather than momentarily reachable, short enough that a genuine
    /// recovery is not held back noticeably. It delays legitimate recovery by exactly this
    /// much, which is the trade.
    /// </para>
    /// </remarks>
    [Range(0, int.MaxValue)]
    public int NativeMinFencedDwellMs { get; set; } = 6000;

    // Raft consensus settings

    /// <summary>
    /// What this node does — Kafka's <c>process.roles</c>: <c>broker</c>, <c>controller</c>,
    /// or both (#168).
    /// </summary>
    /// <remarks>
    /// Both by default, which is combined mode and what every Surgewave node did before this
    /// setting existed. A single broker and an embedded host stay on it; separating the roles
    /// is what makes the metadata quorum smaller than the cluster.
    /// </remarks>
    public string ProcessRoles { get; set; } = Raft.NodeRolesParser.CombinedMode;

    /// <summary>
    /// The nodes that vote on metadata — Kafka's <c>controller.quorum.voters</c>, as
    /// <c>id@host:port</c> entries separated by commas (#168).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Empty means every broker votes, which is the behaviour this cluster had before the
    /// setting existed. Naming a subset makes the rest observers: they receive the metadata
    /// log and serve it, but a write waits only for a majority of the nodes listed here
    /// (#167).
    /// </para>
    /// <para>
    /// Distinct from <see cref="ClusterNodes"/> on purpose — that lists who exists, this lists
    /// who decides. Neither derives from the other, but they are checked against each other:
    /// a voter no broker knows about is a typo that costs the quorum a vote it waits for
    /// forever.
    /// </para>
    /// </remarks>
    public string ControllerQuorumVoters { get; set; } = "";

    /// <summary>
    /// The directory of the Raft metadata log. Unset, it is <c>&lt;DataDirectory&gt;/raft</c>: a broker started
    /// on a fresh data directory starts a fresh metadata log, and two brokers from the same working directory do
    /// not share one. It used to default to ./data/raft regardless of DataDirectory (#196).
    /// </summary>
    public string? RaftDataDirectory { get; set; }

    /// <summary>The Raft metadata log directory in effect: <see cref="RaftDataDirectory"/>, or DataDirectory/raft.</summary>
    public string ResolvedRaftDataDirectory =>
        string.IsNullOrEmpty(RaftDataDirectory) ? Path.Combine(DataDirectory, "raft") : RaftDataDirectory;

    /// <summary>
    /// The shortest time a follower waits for its leader before it stands for election, in milliseconds.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int RaftElectionTimeoutMinMs { get; set; } = 150;

    /// <summary>
    /// The longest time a follower waits for its leader before it stands for election, in milliseconds.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int RaftElectionTimeoutMaxMs { get; set; } = 300;

    /// <summary>How often the leader sends a heartbeat, in milliseconds.</summary>
    [Range(1, int.MaxValue)]
    public int RaftHeartbeatIntervalMs { get; set; } = 50;

    /// <summary>After how long without a majority the leader steps down, in milliseconds.</summary>
    [Range(1, int.MaxValue)]
    public int RaftIsolationTimeoutMs { get; set; } = 10000; // 10 seconds - step down if isolated

    /// <summary>
    /// How long a change of the metadata log's voters may take where the request names no time of its own (#341):
    /// Kafka's RemoveRaftVoter and UpdateRaftVoter carry none.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int RaftVoterChangeTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// How many entries of the metadata log are applied between two snapshots of it (#354). A snapshot takes the place of
    /// the entries it covers, on disk and in memory. 0 takes none and keeps the whole log.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int RaftSnapshotEntries { get; set; } = 10000;

    /// <summary>
    /// How many of the entries a snapshot covers stay in the metadata log, so that a node that is no further behind is
    /// sent those and not the whole snapshot (#354).
    /// </summary>
    [Range(0, int.MaxValue)]
    public int RaftSnapshotRetainedEntries { get; set; } = 1000;

    /// <summary>
    /// Whether a replica that is not in sync may lead a partition whose in-sync replicas are all gone, for the topics that
    /// do not set <c>unclean.leader.election.enable</c> themselves (#298). The active controller's setting decides.
    /// </summary>
    public bool UncleanLeaderElectionEnable { get; set; }

    /// <summary>How long a node tries to connect to another one of the metadata log's quorum (#278).</summary>
    [Range(1, int.MaxValue)]
    public int RaftConnectTimeoutMs { get; set; } = 3000;

    /// <summary>How long one attempt of a request between nodes of the metadata log may take, sent and answered (#278).</summary>
    [Range(1, int.MaxValue)]
    public int RaftRequestTimeoutMs { get; set; } = 5000;

    /// <summary>
    /// Timeout in seconds to wait for peer discovery before starting elections.
    /// This prevents split-brain during sequential broker startup.
    /// Default: 30 seconds. Set to 0 to disable waiting.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int RaftPeerDiscoveryTimeoutSeconds { get; set; } = 30;

    /// <summary>
    /// Partitions of <c>__consumer_offsets</c>, the internal topic whose partition leaders coordinate groups (#204).
    /// Kafka's offsets.topic.num.partitions. Fixed once the topic exists: a group's partition is a hash over it.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int OffsetsTopicNumPartitions { get; set; } = 50;

    /// <summary>
    /// Replication factor of <c>__consumer_offsets</c>, capped at the number of brokers the cluster is configured
    /// with — a single broker gets 1. Kafka's offsets.topic.replication.factor.
    /// </summary>
    [Range(1, short.MaxValue)]
    public short OffsetsTopicReplicationFactor { get; set; } = 3;

    /// <summary>
    /// Partitions of <c>__transaction_state</c>, the internal topic whose partition leaders coordinate transactional
    /// ids (#197). Kafka's transaction.state.log.num.partitions. Fixed once the topic exists: an id's partition is a
    /// hash over it.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int TransactionStateLogNumPartitions { get; set; } = 50;

    /// <summary>
    /// Replication factor of <c>__transaction_state</c>, capped at the number of brokers the cluster is configured
    /// with. Kafka's transaction.state.log.replication.factor.
    /// </summary>
    [Range(1, short.MaxValue)]
    public short TransactionStateLogReplicationFactor { get; set; } = 3;

    /// <summary>
    /// Partitions of <c>__share_group_state</c>, the internal topic whose partition leaders are the share coordinators
    /// that keep share partitions' state (#228). Kafka's share.coordinator.state.topic.num.partitions. Fixed once the
    /// topic exists: a share partition's key is hashed onto it.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int ShareStateTopicNumPartitions { get; set; } = 50;

    /// <summary>
    /// Replication factor of <c>__share_group_state</c>, capped at the number of brokers the cluster is configured
    /// with. Kafka's share.coordinator.state.topic.replication.factor.
    /// </summary>
    [Range(1, short.MaxValue)]
    public short ShareStateTopicReplicationFactor { get; set; } = 3;

    // Auto-rebalancing settings
    /// <summary>Whether partitions are moved on their own to balance the brokers.</summary>
    public bool AutoRebalanceEnabled { get; set; } = true;

    /// <summary>How often the balance is checked, in seconds.</summary>
    [Range(1, int.MaxValue)]
    public int RebalanceCheckIntervalSeconds { get; set; } = 300;

    /// <summary>How uneven the brokers may be before partitions are moved, from 0 to 1.</summary>
    [Range(0.0, 1.0)]
    public double RebalanceImbalanceThreshold { get; set; } = 0.1;

    // Partition reassignment settings
    /// <summary>The most bytes per second a reassignment may copy.</summary>
    [Range(1, long.MaxValue)]
    public long ReassignmentThrottleBytesPerSec { get; set; } = 50_000_000;

    /// <summary>The most partitions that are moved at the same time.</summary>
    [Range(1, int.MaxValue)]
    public int ReassignmentMaxConcurrent { get; set; } = 5;

    // Failure domain / rack-aware settings
    /// <summary>
    /// Minimum number of distinct racks/zones required for replica placement.
    /// 0 means no minimum (validation disabled).
    /// </summary>
    [Range(0, int.MaxValue)]
    public int MinInSyncRacks { get; set; } = 0;

    /// <summary>
    /// Whether to prevent all replicas from being placed in the same rack.
    /// </summary>
    public bool PreventSingleRackReplicas { get; set; } = true;

    /// <summary>
    /// Failure domain validation level: Rack, Zone, Datacenter, or Region.
    /// Uses hierarchical rack format: region/datacenter/zone/rack
    /// </summary>
    [RegularExpression("^(Rack|Zone|Datacenter|Region)$",
        ErrorMessage = "FailureDomainLevel must be one of: Rack, Zone, Datacenter, Region.")]
    public string FailureDomainLevel { get; set; } = "Rack";

    /// <summary>
    /// Placement constraints for replica assignment.
    /// Format: "spread_across:zone" or "prefer:region=us-east"
    /// </summary>
    public string? PlacementConstraints { get; set; }

    /// <summary>
    /// Leader election strategy: PreferredReplica, RackLocal, or LatencyOptimized.
    /// </summary>
    [RegularExpression("^(PreferredReplica|RackLocal|LatencyOptimized)$",
        ErrorMessage = "LeaderElectionStrategy must be one of: PreferredReplica, RackLocal, LatencyOptimized.")]
    public string LeaderElectionStrategy { get; set; } = "PreferredReplica";

    /// <inheritdoc />
    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>(ConfigValidator.ValidateDataAnnotations(this));

        if (Port == ReplicationPort)
            errors.Add($"{nameof(Port)} and {nameof(ReplicationPort)} must be different (both {Port}).");

        if (!string.IsNullOrEmpty(ReplicationBindAddress) && !System.Net.IPAddress.TryParse(ReplicationBindAddress, out _))
            errors.Add($"{nameof(ReplicationBindAddress)} '{ReplicationBindAddress}' is not an IP address.");

        if (HeartbeatTimeoutMs <= HeartbeatIntervalMs)
            errors.Add($"{nameof(HeartbeatTimeoutMs)} must exceed {nameof(HeartbeatIntervalMs)}.");

        // The floor, not a preference: below it a healthy broker whose heartbeat waited
        // out the client's request timeout is expired for being slow, not silent.
        var nativeSessionFloorMs = HeartbeatIntervalMs
            + (int)InterBroker.NativeBrokerLifecycleClient.RequestTimeout.TotalMilliseconds;
        if (NativeSessionTimeoutMs < nativeSessionFloorMs)
        {
            errors.Add(
                $"{nameof(NativeSessionTimeoutMs)} ({NativeSessionTimeoutMs}) must be at least "
                + $"{nameof(HeartbeatIntervalMs)} + the lifecycle request timeout ({nativeSessionFloorMs} ms); "
                + "below that a broker is expired for a heartbeat that was merely slow.");
        }

        // A dwell at or above the session timeout would mean a broker cannot get out of
        // the fence before it is eligible to be expired again — fencing that never lifts.
        if (NativeMinFencedDwellMs >= NativeSessionTimeoutMs)
        {
            errors.Add(
                $"{nameof(NativeMinFencedDwellMs)} ({NativeMinFencedDwellMs}) must be less than "
                + $"{nameof(NativeSessionTimeoutMs)} ({NativeSessionTimeoutMs}); at or above it a fenced "
                + "broker cannot unfence before it can be expired again.");
        }

        if (RaftElectionTimeoutMinMs >= RaftElectionTimeoutMaxMs)
            errors.Add($"{nameof(RaftElectionTimeoutMinMs)} must be less than {nameof(RaftElectionTimeoutMaxMs)}.");

        Raft.ControllerQuorum.Validate(this, errors);

        return errors;
    }

    /// <summary>
    /// Creates a ClusteringConfig from BrokerConfig properties via reflection-free copying.
    /// This factory is called from the Broker project.
    /// </summary>
    public static ClusteringConfig Create(
        int brokerId,
        string host,
        int port,
        string? rack,
        string? clusterId,
        string dataDirectory,
        string clusterNodes,
        int replicationPort,
        int minInSyncReplicas,
        bool allowAutoLeaderRebalance,
        int leaderImbalanceCheckIntervalSeconds,
        int controlledShutdownMaxRetries,
        int heartbeatIntervalMs,
        int heartbeatTimeoutMs,
        int maxHeartbeatFailures,
        string? raftDataDirectory,
        int raftElectionTimeoutMinMs,
        int raftElectionTimeoutMaxMs,
        int raftHeartbeatIntervalMs,
        int raftPeerDiscoveryTimeoutSeconds,
        bool autoRebalanceEnabled,
        int rebalanceCheckIntervalSeconds,
        double rebalanceImbalanceThreshold,
        long reassignmentThrottleBytesPerSec,
        int reassignmentMaxConcurrent,
        string interBrokerTransport = "tcp",
        string interBrokerCertificatePath = "",
        string interBrokerCertificatePassword = "",
        string interBrokerCaCertificatePath = "",
        string processRoles = Raft.NodeRolesParser.CombinedMode,
        string controllerQuorumVoters = "",
        int offsetsTopicNumPartitions = 50,
        short offsetsTopicReplicationFactor = 3,
        int transactionStateLogNumPartitions = 50,
        short transactionStateLogReplicationFactor = 3,
        int shareStateTopicNumPartitions = 50,
        short shareStateTopicReplicationFactor = 3,
        string? replicationBindAddress = null,
        int brokerSessionTimeoutMs = 20000,
        int brokerMinFencedDwellMs = 6000,
        int raftIsolationTimeoutMs = 10000,
        int raftVoterChangeTimeoutMs = 30000,
        int raftSnapshotEntries = 10000,
        int raftSnapshotRetainedEntries = 1000,
        int raftConnectTimeoutMs = 3000,
        int raftRequestTimeoutMs = 5000,
        bool uncleanLeaderElectionEnable = false,
        IReadOnlyList<ListenerSpec>? clientListeners = null,
        int replicaFetchWaitMaxMs = 500,
        int replicaFetchMaxBytes = 1024 * 1024)
    {
        return new ClusteringConfig
        {
            NativeSessionTimeoutMs = brokerSessionTimeoutMs,
            NativeMinFencedDwellMs = brokerMinFencedDwellMs,
            ReplicationBindAddress = replicationBindAddress,
            OffsetsTopicNumPartitions = offsetsTopicNumPartitions,
            OffsetsTopicReplicationFactor = offsetsTopicReplicationFactor,
            TransactionStateLogNumPartitions = transactionStateLogNumPartitions,
            TransactionStateLogReplicationFactor = transactionStateLogReplicationFactor,
            ShareStateTopicNumPartitions = shareStateTopicNumPartitions,
            ShareStateTopicReplicationFactor = shareStateTopicReplicationFactor,
            BrokerId = brokerId,
            Host = host,
            Port = port,
            Rack = rack,
            ClusterId = clusterId,
            DataDirectory = dataDirectory,
            ClusterNodes = clusterNodes,
            ReplicationPort = replicationPort,
            InterBrokerTransport = interBrokerTransport,
            InterBrokerCertificatePath = interBrokerCertificatePath,
            InterBrokerCertificatePassword = interBrokerCertificatePassword,
            InterBrokerCaCertificatePath = interBrokerCaCertificatePath,
            MinInSyncReplicas = minInSyncReplicas,
            ReplicaFetchWaitMaxMs = replicaFetchWaitMaxMs,
            ReplicaFetchMaxBytes = replicaFetchMaxBytes,
            AllowAutoLeaderRebalance = allowAutoLeaderRebalance,
            LeaderImbalanceCheckIntervalSeconds = leaderImbalanceCheckIntervalSeconds,
            ControlledShutdownMaxRetries = controlledShutdownMaxRetries,
            HeartbeatIntervalMs = heartbeatIntervalMs,
            HeartbeatTimeoutMs = heartbeatTimeoutMs,
            MaxHeartbeatFailures = maxHeartbeatFailures,
            RaftDataDirectory = raftDataDirectory,
            RaftElectionTimeoutMinMs = raftElectionTimeoutMinMs,
            RaftElectionTimeoutMaxMs = raftElectionTimeoutMaxMs,
            RaftHeartbeatIntervalMs = raftHeartbeatIntervalMs,
            RaftPeerDiscoveryTimeoutSeconds = raftPeerDiscoveryTimeoutSeconds,
            RaftIsolationTimeoutMs = raftIsolationTimeoutMs,
            RaftVoterChangeTimeoutMs = raftVoterChangeTimeoutMs,
            RaftSnapshotEntries = raftSnapshotEntries,
            RaftSnapshotRetainedEntries = raftSnapshotRetainedEntries,
            RaftConnectTimeoutMs = raftConnectTimeoutMs,
            RaftRequestTimeoutMs = raftRequestTimeoutMs,
            UncleanLeaderElectionEnable = uncleanLeaderElectionEnable,
            AutoRebalanceEnabled = autoRebalanceEnabled,
            RebalanceCheckIntervalSeconds = rebalanceCheckIntervalSeconds,
            RebalanceImbalanceThreshold = rebalanceImbalanceThreshold,
            ReassignmentThrottleBytesPerSec = reassignmentThrottleBytesPerSec,
            ReassignmentMaxConcurrent = reassignmentMaxConcurrent,
            ProcessRoles = processRoles,
            ControllerQuorumVoters = controllerQuorumVoters,
            ClientListeners = clientListeners ?? []
        };
    }
}
