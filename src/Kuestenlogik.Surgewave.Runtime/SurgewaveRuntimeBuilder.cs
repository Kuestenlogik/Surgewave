using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Read;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Runtime;

/// <summary>
/// Fluent builder for configuring and starting a Surgewave broker runtime.
/// Create via <see cref="SurgewaveRuntime.CreateBuilder"/>.
/// </summary>
public sealed class SurgewaveRuntimeBuilder : IStorageConfigurableBuilder
{
    // The default host is the IPv4 loopback address (instead of "localhost"), because
    // Linux getaddrinfo("localhost") likes to return ::1 first and a
    // librdkafka client on v6-disabled or dual-stack-roulette
    // setups then fails to connect. Whoever needs dual stack opts in
    // via WithDualMode() — which also sets the host back to
    // "localhost" so clients try both stacks.
    private string _host = "127.0.0.1";
    private int _port = 0;
    private int _replicationPort = 0;
    private bool _enableDualMode = false;
    private int _brokerId = 0;
    private string? _rack;
    private int _messageMaxBytes = MessageSizeLimit.Default;
    private TimeSpan _initialRebalanceDelay = TimeSpan.Zero;
    private string? _dataDirectory;
    private string _storageEngine = StorageEngines.File;
    private Func<Core.Storage.ILogSegmentFactory>? _customLogSegmentFactory;
    private int _retentionHours = -1;
    private long _retentionBytes = -1;
    private bool _autoCreateTopics = true;
    private int _defaultNumPartitions = 1;
    private short _defaultReplicationFactor = 1;
    private bool _enableCluster = false;
    private bool _enableKafka = true;
    private List<string> _clusterNodes = [];
    private string _processRoles = "broker,controller";
    private string _controllerQuorumVoters = "";
    private string? _clusterId;
    private int? _offsetsTopicNumPartitions;
    private int? _transactionStateLogNumPartitions;
    private int? _shareStateTopicNumPartitions;
    private int _raftElectionTimeoutMinMs = 150;
    private int _raftElectionTimeoutMaxMs = 300;
    private int _raftHeartbeatIntervalMs = 50;
    private int _raftPeerDiscoveryTimeoutSeconds = 30;
    private int _raftSnapshotEntries = 10000;
    private int _raftSnapshotRetainedEntries = 1000;
    private int _heartbeatIntervalMs = 3000;
    private int _heartbeatTimeoutMs = 10000;
    private bool _enableSasl = false;
    private bool _enableTls = false;
    private bool _enableAcl = false;
    private int _shutdownTimeoutSeconds = 5;
    private bool _cleanupOnDispose = true;
    private ILoggerFactory? _loggerFactory;
    private IConfiguration? _configuration;
    private IPartitionAppender? _partitionAppender;
    private DisaggregatedSegmentReader? _disaggregatedReader;
    private BrokerHttpHostFactory? _httpHost;

    internal SurgewaveRuntimeBuilder() { }

    // ==================== Network ====================

    /// <summary>
    /// Sets the host address to bind to.
    /// </summary>
    public SurgewaveRuntimeBuilder WithHost(string host)
    {
        _host = host;
        return this;
    }

    /// <summary>
    /// Sets the port to listen on. Use 0 for automatic assignment.
    /// </summary>
    public SurgewaveRuntimeBuilder WithPort(int port)
    {
        _port = port;
        return this;
    }

    /// <summary>
    /// Sets the replication port. Use 0 for automatic assignment.
    /// </summary>
    public SurgewaveRuntimeBuilder WithReplicationPort(int port)
    {
        _replicationPort = port;
        return this;
    }

    /// <summary>
    /// Enables dual-stack listening (IPv4 + IPv6). Default false; in that case
    /// the broker binds to 127.0.0.1 and the host stays 127.0.0.1 — the
    /// deterministic path for tests/dev/CI without IPv6 roulette. With
    /// `enable: true` we switch to IPv6Any+DualMode and set the
    /// default host back to "localhost" so clients can try both
    /// stacks. A host that was set explicitly to something else
    /// is left untouched.
    /// </summary>
    public SurgewaveRuntimeBuilder WithDualMode(bool enable = true)
    {
        _enableDualMode = enable;
        if (enable && _host == "127.0.0.1")
        {
            _host = "localhost";
        }
        return this;
    }

    /// <summary>
    /// Disables dual-stack socket binding, forcing IPv4 only.
    /// Equivalent to WithDualMode(false).
    /// </summary>
    public SurgewaveRuntimeBuilder WithIPv4Only()
    {
        _enableDualMode = false;
        return this;
    }

    // ==================== Identity ====================

    /// <summary>
    /// Sets the broker ID.
    /// </summary>
    public SurgewaveRuntimeBuilder WithBrokerId(int brokerId)
    {
        _brokerId = brokerId;
        return this;
    }

    /// <summary>
    /// How long the first members of a consumer group are waited for, Kafka's <c>group.initial.rebalance.delay.ms</c>
    /// (#286). None by default: an embedded broker is mostly met by one consumer that wants its records at once. The
    /// broker application waits 3 seconds, as Kafka does.
    /// </summary>
    public SurgewaveRuntimeBuilder WithInitialRebalanceDelay(TimeSpan delay)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        _initialRebalanceDelay = delay;
        return this;
    }

    /// <summary>
    /// Sets how large a produced message may be, in a topic without a <c>max.message.bytes</c> of its own.
    /// </summary>
    public SurgewaveRuntimeBuilder WithMessageMaxBytes(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        _messageMaxBytes = bytes;
        return this;
    }

    /// <summary>
    /// Sets the rack or availability zone the broker is in: a topic's replicas are spread over the racks, and the
    /// rack-aware assignor gives a partition to a consumer in its leader's.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRack(string? rack)
    {
        _rack = rack;
        return this;
    }

    // ==================== Storage ====================

    /// <summary>
    /// Sets the data directory for logs and state.
    /// If not set, uses a temporary directory.
    /// </summary>
    public SurgewaveRuntimeBuilder WithDataDirectory(string directory)
    {
        _dataDirectory = directory;
        return this;
    }

    /// <summary>
    /// Sets the storage engine by name.
    /// Note: This is ignored if WithStorage() is used.
    /// See <see cref="StorageEngines"/> for well-known engine names.
    /// </summary>
    public SurgewaveRuntimeBuilder WithStorageEngine(string engine)
    {
        _storageEngine = engine;
        return this;
    }

    /// <summary>
    /// Sets a custom log segment factory for storage.
    /// This takes precedence over StorageEngine.
    /// Prefer using extension methods like WithRocksDbStorage(), WithSqliteStorage(), etc.
    /// </summary>
    public SurgewaveRuntimeBuilder WithStorage(Func<ILogSegmentFactory> factory)
    {
        _customLogSegmentFactory = factory;
        return this;
    }

    /// <summary>
    /// Sets a custom log segment factory for storage.
    /// This takes precedence over StorageEngine.
    /// Prefer using extension methods like WithRocksDbStorage(), WithSqliteStorage(), etc.
    /// </summary>
    public SurgewaveRuntimeBuilder WithStorage(ILogSegmentFactory factory)
    {
        _customLogSegmentFactory = () => factory;
        return this;
    }

    /// <summary>
    /// Explicit seam for the storage-engine extension packages (see
    /// <see cref="IStorageConfigurableBuilder"/>): they live below the runtime and must not
    /// reference it, so their fluent With*Storage() methods bind against the interface.
    /// </summary>
    void IStorageConfigurableBuilder.UseStorage(Func<ILogSegmentFactory> factory)
        => WithStorage(factory);

    /// <summary>
    /// Sets the retention period in hours. Use -1 for infinite.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRetentionHours(int hours)
    {
        _retentionHours = hours;
        return this;
    }

    /// <summary>
    /// Sets the maximum log size in bytes. Use -1 for unlimited.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRetentionBytes(long bytes)
    {
        _retentionBytes = bytes;
        return this;
    }

    // ==================== Topics ====================

    /// <summary>
    /// Enables or disables automatic topic creation.
    /// </summary>
    public SurgewaveRuntimeBuilder WithAutoCreateTopics(bool enable = true)
    {
        _autoCreateTopics = enable;
        return this;
    }

    /// <summary>
    /// Sets the default number of partitions for auto-created topics.
    /// </summary>
    public SurgewaveRuntimeBuilder WithPartitions(int partitions)
    {
        _defaultNumPartitions = partitions;
        return this;
    }

    /// <summary>
    /// Sets the default replication factor for auto-created topics.
    /// </summary>
    public SurgewaveRuntimeBuilder WithReplicationFactor(short factor)
    {
        _defaultReplicationFactor = factor;
        return this;
    }

    // ==================== Cluster ====================

    /// <summary>
    /// Enables cluster mode with the specified nodes.
    /// </summary>
    /// <param name="nodes">List of nodes in format "brokerId:host:port".</param>
    public SurgewaveRuntimeBuilder WithCluster(params string[] nodes)
    {
        _enableCluster = true;
        _clusterNodes = [.. nodes];
        return this;
    }

    /// <summary>
    /// Enables cluster mode with the specified nodes.
    /// </summary>
    public SurgewaveRuntimeBuilder WithCluster(IEnumerable<string> nodes)
    {
        _enableCluster = true;
        _clusterNodes = nodes.ToList();
        return this;
    }

    /// <summary>
    /// States which nodes vote on metadata, as <c>id@host:port</c> entries (#168).
    /// </summary>
    /// <remarks>
    /// Required once <see cref="WithCluster(string[])"/> names other brokers: derived voter sets
    /// disagree between brokers and elect one controller each (#172). Nodes not listed become
    /// observers — they receive and serve the metadata log without voting on it.
    /// </remarks>
    public SurgewaveRuntimeBuilder WithControllerQuorum(string voters)
    {
        _controllerQuorumVoters = voters;
        return this;
    }

    /// <summary>
    /// Sets the cluster id (#203). Without one the cluster generates its id once, and every broker persists it.
    /// </summary>
    public SurgewaveRuntimeBuilder WithClusterId(string? clusterId)
    {
        _clusterId = clusterId;
        return this;
    }

    /// <summary>
    /// Sets how many partitions <c>__consumer_offsets</c> gets — the internal topic whose partition leaders
    /// coordinate groups (#204). A test cluster that does not need Kafka's 50 can keep replication light.
    /// </summary>
    public SurgewaveRuntimeBuilder WithOffsetsTopicPartitions(int partitions)
    {
        _offsetsTopicNumPartitions = partitions;
        return this;
    }

    /// <summary>
    /// Sets how many partitions <c>__share_group_state</c> gets — the internal topic whose partition leaders keep the
    /// share partitions' state (#228).
    /// </summary>
    public SurgewaveRuntimeBuilder WithShareStateTopicPartitions(int partitions)
    {
        _shareStateTopicNumPartitions = partitions;
        return this;
    }

    /// <summary>
    /// Sets how many partitions <c>__transaction_state</c> gets — the internal topic whose partition leaders
    /// coordinate transactional ids (#197).
    /// </summary>
    public SurgewaveRuntimeBuilder WithTransactionStateLogPartitions(int partitions)
    {
        _transactionStateLogNumPartitions = partitions;
        return this;
    }

    /// <summary>
    /// Sets what this node does — <c>broker</c>, <c>controller</c>, or both (#168).
    /// </summary>
    /// <remarks>
    /// A node with the controller role that the quorum does not name follows the metadata log without a vote
    /// until it is added to the voters; a node that is never to vote says <c>broker</c>.
    /// </remarks>
    public SurgewaveRuntimeBuilder WithProcessRoles(string roles)
    {
        _processRoles = roles;
        return this;
    }

    /// <summary>
    /// Enables or disables the Kafka wire protocol (default: enabled). When
    /// disabled the embedded broker runs native-only — no Kafka handler array,
    /// no dispatcher, and Kafka connections are rejected (#58).
    /// </summary>
    public SurgewaveRuntimeBuilder WithKafka(bool enable = true)
    {
        _enableKafka = enable;
        return this;
    }

    /// <summary>
    /// Runs the embedded broker native-only (Kafka wire protocol disabled).
    /// Shorthand for <c>WithKafka(false)</c> (#58).
    /// </summary>
    public SurgewaveRuntimeBuilder WithoutKafka()
    {
        _enableKafka = false;
        return this;
    }

    /// <summary>
    /// Configures Raft election timeouts.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRaftElectionTimeout(int minMs, int maxMs)
    {
        _raftElectionTimeoutMinMs = minMs;
        _raftElectionTimeoutMaxMs = maxMs;
        return this;
    }

    /// <summary>
    /// Sets the Raft heartbeat interval.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRaftHeartbeatInterval(int intervalMs)
    {
        _raftHeartbeatIntervalMs = intervalMs;
        return this;
    }

    /// <summary>
    /// Sets the timeout in seconds to wait for peer discovery before starting elections.
    /// Set to 0 to disable waiting. Default: 30 seconds.
    /// </summary>
    public SurgewaveRuntimeBuilder WithRaftPeerDiscoveryTimeout(int timeoutSeconds)
    {
        _raftPeerDiscoveryTimeoutSeconds = timeoutSeconds;
        return this;
    }

    /// <summary>
    /// Sets how often a snapshot takes the place of the first entries of the metadata log.
    /// </summary>
    /// <param name="entries">How many entries are applied between two snapshots; 0 takes none. Default: 10000.</param>
    /// <param name="retainedEntries">How many of the entries a snapshot covers stay in the log. Default: 1000.</param>
    public SurgewaveRuntimeBuilder WithRaftSnapshots(int entries, int retainedEntries = 1000)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(entries);
        ArgumentOutOfRangeException.ThrowIfNegative(retainedEntries);
        _raftSnapshotEntries = entries;
        _raftSnapshotRetainedEntries = retainedEntries;
        return this;
    }

    /// <summary>
    /// Sets the cluster heartbeat interval.
    /// </summary>
    public SurgewaveRuntimeBuilder WithHeartbeatInterval(int intervalMs)
    {
        _heartbeatIntervalMs = intervalMs;
        return this;
    }

    /// <summary>
    /// Sets the cluster heartbeat timeout.
    /// </summary>
    public SurgewaveRuntimeBuilder WithHeartbeatTimeout(int timeoutMs)
    {
        _heartbeatTimeoutMs = timeoutMs;
        return this;
    }

    // ==================== Security ====================

    /// <summary>
    /// Enables or disables SASL authentication.
    /// </summary>
    public SurgewaveRuntimeBuilder WithSasl(bool enable = true)
    {
        _enableSasl = enable;
        return this;
    }

    /// <summary>
    /// Enables or disables TLS/SSL.
    /// </summary>
    public SurgewaveRuntimeBuilder WithTls(bool enable = true)
    {
        _enableTls = enable;
        return this;
    }

    /// <summary>
    /// Enables or disables ACL authorization.
    /// </summary>
    public SurgewaveRuntimeBuilder WithAcl(bool enable = true)
    {
        _enableAcl = enable;
        return this;
    }

    // ==================== Lifecycle ====================

    /// <summary>
    /// Sets the shutdown timeout in seconds.
    /// </summary>
    public SurgewaveRuntimeBuilder WithShutdownTimeout(int seconds)
    {
        _shutdownTimeoutSeconds = seconds;
        return this;
    }

    /// <summary>
    /// Enables or disables cleanup of data directory on dispose.
    /// </summary>
    public SurgewaveRuntimeBuilder WithCleanup(bool cleanup = true)
    {
        _cleanupOnDispose = cleanup;
        return this;
    }

    // ==================== Logging ====================

    /// <summary>
    /// Sets the logger factory for the runtime.
    /// </summary>
    public SurgewaveRuntimeBuilder WithLogging(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
        return this;
    }

    /// <summary>
    /// Installs a disaggregated-aware partition appender that intercepts the
    /// broker's Produce write path (ADR-014, G21). Pass a
    /// <see cref="RoutingPartitionAppender"/> composed with your
    /// <c>StatelessAgent</c> + storage-mode-lookup; the runtime hands it to
    /// the Kafka + Native produce handlers. Omit to keep the pre-G21
    /// behaviour (direct <c>LogManager.AppendBatchAsync</c>).
    /// </summary>
    public SurgewaveRuntimeBuilder WithPartitionAppender(IPartitionAppender partitionAppender)
    {
        _partitionAppender = partitionAppender;
        return this;
    }

    /// <summary>
    /// Installs a disaggregated read fallback for the broker's Fetch path
    /// (ADR-014, G21). When set, fetches against disaggregated topics
    /// consult the partition manifest first and serve trimmed offsets from
    /// the object store before falling back to the local WAL. Required
    /// alongside <c>WalFlusherOptions.TrimAfterFlush</c> — without the
    /// reader, trimmed offsets would be unreachable.
    /// </summary>
    public SurgewaveRuntimeBuilder WithDisaggregatedReader(DisaggregatedSegmentReader reader)
    {
        _disaggregatedReader = reader;
        return this;
    }

    // ==================== Configuration ====================

    /// <summary>
    /// Configures the broker from a section of the host's configuration, by the names the settings have in the broker
    /// application's section <c>Surgewave</c> (#206): every one of them, the users of SASL and the certificate of TLS as
    /// the ports and the cluster.
    /// </summary>
    /// <remarks>
    /// A setting the section does not name keeps what this builder has, so the broker still listens on a free port of
    /// the loopback address where the section names no other. What is set on the builder after this call wins. The
    /// broker is in a cluster where the section names <c>ClusterNodes</c> or <c>ControllerQuorumVoters</c>.
    /// </remarks>
    /// <param name="section">The section, e.g. <c>configuration.GetSection("Surgewave")</c>.</param>
    public SurgewaveRuntimeBuilder WithConfiguration(IConfiguration section)
    {
        ArgumentNullException.ThrowIfNull(section);
        _configuration = section;

        _host = Named(nameof(BrokerConfig.Host), _host);
        _port = Named(nameof(BrokerConfig.Port), _port);
        _replicationPort = Named(nameof(BrokerConfig.ReplicationPort), _replicationPort);
        _enableDualMode = Named(nameof(BrokerConfig.EnableDualMode), _enableDualMode);
        _brokerId = Named(nameof(BrokerConfig.BrokerId), _brokerId);
        _rack = Named(nameof(BrokerConfig.Rack), _rack);
        _messageMaxBytes = Named(nameof(BrokerConfig.MessageMaxBytes), _messageMaxBytes);
        _initialRebalanceDelay = TimeSpan.FromMilliseconds(
            Named(nameof(BrokerConfig.GroupInitialRebalanceDelayMs), (int)_initialRebalanceDelay.TotalMilliseconds));
        _dataDirectory = Named(nameof(BrokerConfig.DataDirectory), _dataDirectory);
        _storageEngine = Named(nameof(BrokerConfig.StorageEngine), _storageEngine);
        _retentionHours = Named(nameof(BrokerConfig.LogRetentionHours), _retentionHours);
        _retentionBytes = Named(nameof(BrokerConfig.LogRetentionBytes), _retentionBytes);
        _autoCreateTopics = Named(nameof(BrokerConfig.AutoCreateTopics), _autoCreateTopics);
        _defaultNumPartitions = Named(nameof(BrokerConfig.DefaultNumPartitions), _defaultNumPartitions);
        _defaultReplicationFactor = Named(nameof(BrokerConfig.DefaultReplicationFactor), _defaultReplicationFactor);
        _shutdownTimeoutSeconds = Named(nameof(BrokerConfig.ShutdownTimeoutSeconds), _shutdownTimeoutSeconds);
        _enableKafka = Named("Kafka:Enabled", _enableKafka);

        if (section[nameof(BrokerConfig.ClusterNodes)] is { Length: > 0 } nodes)
            WithCluster(nodes.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        if (section[nameof(BrokerConfig.ControllerQuorumVoters)] is { Length: > 0 } voters)
        {
            _enableCluster = true;
            _controllerQuorumVoters = voters;
        }

        _processRoles = Named(nameof(BrokerConfig.ProcessRoles), _processRoles);
        _clusterId = Named(nameof(BrokerConfig.ClusterId), _clusterId);
        _offsetsTopicNumPartitions = Named(nameof(BrokerConfig.OffsetsTopicNumPartitions), _offsetsTopicNumPartitions);
        _transactionStateLogNumPartitions = Named(nameof(BrokerConfig.TransactionStateLogNumPartitions), _transactionStateLogNumPartitions);
        _shareStateTopicNumPartitions = Named(nameof(BrokerConfig.ShareStateTopicNumPartitions), _shareStateTopicNumPartitions);
        _raftElectionTimeoutMinMs = Named(nameof(BrokerConfig.RaftElectionTimeoutMinMs), _raftElectionTimeoutMinMs);
        _raftElectionTimeoutMaxMs = Named(nameof(BrokerConfig.RaftElectionTimeoutMaxMs), _raftElectionTimeoutMaxMs);
        _raftHeartbeatIntervalMs = Named(nameof(BrokerConfig.RaftHeartbeatIntervalMs), _raftHeartbeatIntervalMs);
        _raftPeerDiscoveryTimeoutSeconds = Named(nameof(BrokerConfig.RaftPeerDiscoveryTimeoutSeconds), _raftPeerDiscoveryTimeoutSeconds);
        _raftSnapshotEntries = Named(nameof(BrokerConfig.RaftSnapshotEntries), _raftSnapshotEntries);
        _raftSnapshotRetainedEntries = Named(nameof(BrokerConfig.RaftSnapshotRetainedEntries), _raftSnapshotRetainedEntries);
        _heartbeatIntervalMs = Named(nameof(BrokerConfig.HeartbeatIntervalMs), _heartbeatIntervalMs);
        _heartbeatTimeoutMs = Named(nameof(BrokerConfig.HeartbeatTimeoutMs), _heartbeatTimeoutMs);

        _enableSasl = Named("Security:SaslEnabled", _enableSasl);
        _enableTls = Named("Security:TlsEnabled", _enableTls);
        _enableAcl = Named("Security:AclEnabled", _enableAcl);
        return this;

        T Named<T>(string key, T otherwise) => section[key] is null ? otherwise : section.GetValue(key, otherwise)!;
    }

    /// <summary>
    /// Applies configuration from a BrokerConfig instance.
    /// </summary>
    public SurgewaveRuntimeBuilder ConfigureFrom(BrokerConfig config)
    {
        _host = config.Host;
        _port = config.Port;
        _brokerId = config.BrokerId;
        _rack = config.Rack;
        _messageMaxBytes = config.MessageMaxBytes;
        _initialRebalanceDelay = TimeSpan.FromMilliseconds(config.GroupInitialRebalanceDelayMs);
        _dataDirectory = config.DataDirectory;
        _storageEngine = config.StorageEngine;
        _autoCreateTopics = config.AutoCreateTopics;
        _defaultNumPartitions = config.DefaultNumPartitions;
        _defaultReplicationFactor = config.DefaultReplicationFactor;
        _retentionHours = config.LogRetentionHours;
        _retentionBytes = config.LogRetentionBytes;
        _enableCluster = !string.IsNullOrEmpty(config.ClusterNodes);
        _clusterId = config.ClusterId;
        _enableSasl = config.Security.SaslEnabled;
        _enableTls = config.Security.TlsEnabled;
        _enableAcl = config.Security.AclEnabled;
        return this;
    }

    // ==================== Build ====================

    /// <summary>
    /// Has the broker served over HTTP by what <paramref name="factory"/> makes. The API is that of a broker with a
    /// controller and a metadata log, so the broker becomes a cluster of one unless it is part of a larger one.
    /// </summary>
    internal SurgewaveRuntimeBuilder WithHttpHost(BrokerHttpHostFactory factory)
    {
        _httpHost = factory;
        _enableCluster = true;
        return this;
    }

    /// <summary>
    /// Builds the runtime options without starting the broker.
    /// </summary>
    public SurgewaveRuntimeOptions Build() => new()
    {
        Host = _host,
        Port = _port,
        ReplicationPort = _replicationPort,
        EnableDualMode = _enableDualMode,
        BrokerId = _brokerId,
        Rack = _rack,
        MessageMaxBytes = _messageMaxBytes,
        InitialRebalanceDelay = _initialRebalanceDelay,
        DataDirectory = _dataDirectory,
        StorageEngine = _storageEngine,
        CustomLogSegmentFactory = _customLogSegmentFactory,
        RetentionHours = _retentionHours,
        RetentionBytes = _retentionBytes,
        AutoCreateTopics = _autoCreateTopics,
        DefaultNumPartitions = _defaultNumPartitions,
        DefaultReplicationFactor = _defaultReplicationFactor,
        EnableCluster = _enableCluster,
        EnableKafka = _enableKafka,
        ClusterNodes = _clusterNodes,
        ProcessRoles = _processRoles,
        ControllerQuorumVoters = _controllerQuorumVoters,
        ClusterId = _clusterId,
        OffsetsTopicNumPartitions = _offsetsTopicNumPartitions,
        TransactionStateLogNumPartitions = _transactionStateLogNumPartitions,
        ShareStateTopicNumPartitions = _shareStateTopicNumPartitions,
        RaftElectionTimeoutMinMs = _raftElectionTimeoutMinMs,
        RaftElectionTimeoutMaxMs = _raftElectionTimeoutMaxMs,
        RaftHeartbeatIntervalMs = _raftHeartbeatIntervalMs,
        RaftPeerDiscoveryTimeoutSeconds = _raftPeerDiscoveryTimeoutSeconds,
        RaftSnapshotEntries = _raftSnapshotEntries,
        RaftSnapshotRetainedEntries = _raftSnapshotRetainedEntries,
        HeartbeatIntervalMs = _heartbeatIntervalMs,
        HeartbeatTimeoutMs = _heartbeatTimeoutMs,
        EnableSasl = _enableSasl,
        EnableTls = _enableTls,
        EnableAcl = _enableAcl,
        ShutdownTimeoutSeconds = _shutdownTimeoutSeconds,
        CleanupOnDispose = _cleanupOnDispose,
        LoggerFactory = _loggerFactory,
        Configuration = _configuration,
        PartitionAppender = _partitionAppender,
        DisaggregatedReader = _disaggregatedReader,
        HttpHost = _httpHost,
    };
}
