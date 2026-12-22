using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Read;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Runtime;

/// <summary>
/// Configuration options for a Surgewave broker runtime.
/// Use <see cref="SurgewaveRuntime.CreateBuilder"/> to create instances via fluent API.
/// </summary>
public sealed record SurgewaveRuntimeOptions
{
    // ==================== Network Options ====================

    /// <summary>
    /// Host address to bind to. Defaults to "localhost".
    /// </summary>
    public string Host { get; init; } = "127.0.0.1";

    /// <summary>
    /// Port to listen on. Use 0 for automatic port assignment.
    /// Defaults to 0 for automatic assignment.
    /// </summary>
    public int Port { get; init; } = 0;

    /// <summary>
    /// Port for inter-broker replication. Use 0 for automatic assignment.
    /// </summary>
    public int ReplicationPort { get; init; } = 0;

    /// <summary>
    /// Enable dual-stack socket binding (IPv4 + IPv6).
    /// When true and Host is "localhost", binds to IPv6Any with DualMode enabled,
    /// and the runtime advertises "localhost" so clients can pick either stack.
    /// When false (default), binds to IPv4 loopback (127.0.0.1) and advertises
    /// 127.0.0.1 explicitly — deterministic for tests, dev setups and CI
    /// containers, in which Linux getaddrinfo("localhost") likes to return ::1 first,
    /// while the ::1 connect can be refused depending on the routing/kernel
    /// config. Opt-in for dual-stack setups.
    /// </summary>
    public bool EnableDualMode { get; init; } = false;

    // ==================== Identity Options ====================

    /// <summary>
    /// Broker ID. Defaults to 0.
    /// </summary>
    public int BrokerId { get; init; } = 0;

    /// <summary>
    /// The rack or availability zone the broker is in. Null leaves it unnamed.
    /// </summary>
    public string? Rack { get; init; }

    /// <summary>
    /// How large a produced message may be, in a topic without a <c>max.message.bytes</c> of its own.
    /// </summary>
    public int MessageMaxBytes { get; init; } = MessageSizeLimit.Default;

    /// <summary>How long the first members of a consumer group are waited for (#286); none by default.</summary>
    public TimeSpan InitialRebalanceDelay { get; init; }

    // ==================== Storage Options ====================

    /// <summary>
    /// Data directory for logs and state. If null, uses a temporary directory
    /// that is automatically cleaned up on disposal.
    /// </summary>
    public string? DataDirectory { get; init; }

    /// <summary>
    /// Storage engine name for the broker logs.
    /// "file": Uses memory-mapped files with disk persistence (default).
    /// "memory": Uses in-memory storage without disk I/O (ephemeral, ideal for testing).
    /// Ignored when CustomLogSegmentFactory is set.
    /// See <see cref="Kuestenlogik.Surgewave.Core.Storage.StorageEngines"/> for well-known engine names.
    /// </summary>
    public string StorageEngine { get; init; } = StorageEngines.File;

    /// <summary>
    /// Custom log segment factory for advanced storage configurations.
    /// When set, this takes precedence over StorageEngine.
    /// Set via builder extension methods like WithRocksDbStorage(), WithSqliteStorage(), etc.
    /// </summary>
    public Func<Core.Storage.ILogSegmentFactory>? CustomLogSegmentFactory { get; init; }

    /// <summary>
    /// Retention period in hours. -1 for infinite retention.
    /// </summary>
    public int RetentionHours { get; init; } = -1;

    /// <summary>
    /// Maximum log size in bytes. -1 for unlimited.
    /// </summary>
    public long RetentionBytes { get; init; } = -1;

    // ==================== Topic Options ====================

    /// <summary>
    /// Whether to automatically create topics when they don't exist.
    /// Defaults to true.
    /// </summary>
    public bool AutoCreateTopics { get; init; } = true;

    /// <summary>
    /// Default number of partitions for auto-created topics.
    /// Defaults to 1.
    /// </summary>
    public int DefaultNumPartitions { get; init; } = 1;

    /// <summary>
    /// Default replication factor for auto-created topics.
    /// Defaults to 1 (single node).
    /// </summary>
    public short DefaultReplicationFactor { get; init; } = 1;

    // ==================== Cluster Options ====================

    /// <summary>
    /// Enable cluster mode. When true, the broker will participate in a cluster.
    /// Defaults to false (standalone mode).
    /// </summary>
    public bool EnableCluster { get; init; } = false;

    /// <summary>
    /// Enable the Kafka wire protocol. Defaults to <c>true</c> (identical to
    /// today). When <c>false</c>, the embedded broker runs NATIVE-ONLY: no Kafka
    /// handler array, no dispatcher, and Kafka connections are rejected. The
    /// native protocol still works. Mirrors <c>Surgewave:Kafka:Enabled</c> on the
    /// standalone broker (#58).
    /// </summary>
    public bool EnableKafka { get; init; } = true;

    /// <summary>
    /// List of other brokers in the cluster (format: "brokerId:host:port").
    /// Example: ["1:localhost:10092", "2:localhost:10093"]
    /// </summary>
    public List<string> ClusterNodes { get; init; } = [];

    /// <summary>
    /// What this node does — Kafka's <c>process.roles</c>: <c>broker</c>, <c>controller</c>, or
    /// both (#168). Both by default, which is combined mode.
    /// </summary>
    public string ProcessRoles { get; init; } = "broker,controller";

    /// <summary>
    /// The nodes that vote on metadata, as <c>id@host:port</c> entries (#168).
    /// </summary>
    /// <remarks>
    /// Required once <see cref="ClusterNodes"/> names other brokers: a derived voter set differs
    /// between brokers and elects one controller each (#172). A lone broker needs none — a
    /// one-node quorum has nothing to disagree with.
    /// </remarks>
    public string ControllerQuorumVoters { get; init; } = "";

    /// <summary>
    /// The cluster id (#203). Unset, the cluster generates one once and every broker persists it; set, it is the id
    /// the cluster gets, and a broker that persisted another refuses to start.
    /// </summary>
    public string? ClusterId { get; init; }

    /// <summary>Partitions of <c>__consumer_offsets</c> (#204); null keeps the broker default.</summary>
    public int? OffsetsTopicNumPartitions { get; init; }

    /// <summary>Partitions of <c>__transaction_state</c> (#197); null keeps the broker default.</summary>
    public int? TransactionStateLogNumPartitions { get; init; }

    /// <summary>Partitions of <c>__share_group_state</c> (#228); null keeps the broker default.</summary>
    public int? ShareStateTopicNumPartitions { get; init; }

    /// <summary>
    /// Minimum election timeout in milliseconds (Raft).
    /// </summary>
    public int RaftElectionTimeoutMinMs { get; init; } = 150;

    /// <summary>
    /// Maximum election timeout in milliseconds (Raft).
    /// </summary>
    public int RaftElectionTimeoutMaxMs { get; init; } = 300;

    /// <summary>
    /// Raft heartbeat interval in milliseconds.
    /// </summary>
    public int RaftHeartbeatIntervalMs { get; init; } = 50;

    /// <summary>
    /// Timeout in seconds to wait for peer discovery before starting elections.
    /// Set to 0 to disable waiting. Default: 30 seconds.
    /// </summary>
    public int RaftPeerDiscoveryTimeoutSeconds { get; init; } = 30;

    /// <summary>
    /// How many entries of the metadata log are applied between two snapshots of it. 0 takes none and keeps the whole
    /// log. Default: 10000.
    /// </summary>
    public int RaftSnapshotEntries { get; init; } = 10000;

    /// <summary>
    /// How many of the entries a snapshot covers stay in the metadata log, for a node that is a little behind.
    /// Default: 1000.
    /// </summary>
    public int RaftSnapshotRetainedEntries { get; init; } = 1000;

    /// <summary>
    /// Heartbeat interval in milliseconds.
    /// </summary>
    public int HeartbeatIntervalMs { get; init; } = 3000;

    /// <summary>
    /// Heartbeat timeout in milliseconds. Broker is considered dead after this.
    /// </summary>
    public int HeartbeatTimeoutMs { get; init; } = 10000;

    // ==================== Security Options ====================

    /// <summary>
    /// Enable SASL authentication.
    /// </summary>
    public bool EnableSasl { get; init; } = false;

    /// <summary>
    /// Enable TLS/SSL.
    /// </summary>
    public bool EnableTls { get; init; } = false;

    /// <summary>
    /// Enable ACL authorization.
    /// </summary>
    public bool EnableAcl { get; init; } = false;

    // ==================== Configuration ====================

    /// <summary>
    /// The configuration section the broker's settings are in, by the names they have in the broker application's
    /// section <c>Surgewave</c>: for every setting that has no option here, such as the users of SASL, the certificate
    /// of TLS, further listeners, quotas or the audit log. What an option here says wins over it. Set it with
    /// <see cref="SurgewaveRuntimeBuilder.WithConfiguration"/>, which takes the options from it as well.
    /// </summary>
    public IConfiguration? Configuration { get; init; }

    // ==================== Lifecycle Options ====================

    /// <summary>
    /// Shutdown timeout in seconds when disposing the broker.
    /// </summary>
    public int ShutdownTimeoutSeconds { get; init; } = 5;

    /// <summary>
    /// Whether to delete the data directory on disposal.
    /// Defaults to true when DataDirectory is null (temp directory).
    /// </summary>
    public bool CleanupOnDispose { get; init; } = true;

    // ==================== Storage routing ====================

    /// <summary>
    /// Optional <see cref="IPartitionAppender"/> that intercepts the broker's
    /// Produce write path (ADR-014, G21). When null (default) the broker
    /// uses the classical <c>LogManager.AppendBatchAsync</c> route, identical
    /// to pre-G21 behaviour. When set, the runtime hands the appender to
    /// the Kafka + Native produce handlers so disaggregated topics are
    /// dispatched to the right backing store. Operators / plugins compose
    /// this themselves (typically a
    /// <see cref="Storage.Disaggregated.Routing.RoutingPartitionAppender"/>
    /// wrapping the default delegate plus their <c>StatelessAgent</c>).
    /// </summary>
    public IPartitionAppender? PartitionAppender { get; init; }

    /// <summary>
    /// Optional <see cref="DisaggregatedSegmentReader"/> that intercepts the
    /// broker's Fetch read path. When the requested offset has been flushed
    /// to the object store and the manifest knows the stream object key,
    /// the reader hands back the bytes from S3 instead of hitting the local
    /// WAL. Required for safe <c>WalFlusherOptions.TrimAfterFlush</c> usage.
    /// Null = direct LogManager read (pre-G21 behaviour).
    /// </summary>
    public DisaggregatedSegmentReader? DisaggregatedReader { get; init; }

    // ==================== Internal ====================

    /// <summary>
    /// Logger factory for the runtime. Set via builder.
    /// </summary>
    internal ILoggerFactory? LoggerFactory { get; init; }

    /// <summary>
    /// Makes what serves the broker over HTTP from the broker's services, its configuration and the section
    /// <c>Surgewave</c> its parts read. Null for a broker without that. Set by <c>WithHttpApi</c> of the hosting package,
    /// which has ASP.NET Core; this one does without.
    /// </summary>
    internal BrokerHttpHostFactory? HttpHost { get; init; }

    /// <summary>
    /// Starts the Surgewave broker with these options.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token for startup.</param>
    /// <returns>A running SurgewaveRuntime instance.</returns>
    public Task<SurgewaveRuntime> StartAsync(CancellationToken cancellationToken = default)
        => SurgewaveRuntime.StartAsync(this, cancellationToken);
}
