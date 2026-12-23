using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Api.GraphQL;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.Security.OAuthBearer;
using Kuestenlogik.Surgewave.Broker.Telemetry;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Storage;
// Enterprise plugin: Kuestenlogik.Surgewave.Replication
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Schema.Registry.Evolution;
using Kuestenlogik.Surgewave.Schema.Registry.Linking;
using Kuestenlogik.Surgewave.Schema.Registry.Migration;
using Kuestenlogik.Surgewave.Wasm;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Broker configuration - bound from appsettings.json "Surgewave" section
/// </summary>
public sealed class BrokerConfig : IValidatableConfig, IBrokerConfigView
{
    /// <summary>
    /// Configuration section name in appsettings.json
    /// </summary>
    public const string SectionName = "Surgewave";

    /// <inheritdoc/>
    [Range(0, int.MaxValue)]
    public int BrokerId { get; set; } = 0;

    /// <inheritdoc/>
    [Required]
    [MinLength(1)]
    public string Host { get; set; } = "localhost";

    /// <inheritdoc/>
    [Range(1, 65535)]
    public int Port { get; set; } = KafkaConstants.Ports.Kafka;

    /// <summary>
    /// Has clients told 127.0.0.1 where that alone is what the listener binds, so that they (librdkafka) do not resolve
    /// <c>localhost</c> to ::1.
    /// </summary>
    internal void AdvertiseLoopbackByAddress()
    {
        if (string.IsNullOrEmpty(BindAddress) && !EnableDualMode && Host.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            Host = "127.0.0.1";
    }

    /// <summary>
    /// The address the client listener binds, where that is not <see cref="Host"/>: an IP address, <c>0.0.0.0</c> or
    /// <c>::</c> for every interface. Kafka's <c>listeners</c> next to <c>advertised.listeners</c>.
    /// </summary>
    /// <remarks>
    /// <see cref="Host"/> is what clients and the other brokers are told to connect to. Unset, the listener binds
    /// <see cref="Host"/> itself, which therefore has to be <c>localhost</c> or an IP address. A broker in a container
    /// or a pod is known by a DNS name and has no fixed address to bind: it sets <see cref="Host"/> to the name and
    /// this to a wildcard.
    /// </remarks>
    public string? BindAddress { get; set; }

    /// <summary>
    /// Further client listeners, each with the address its clients are told for the brokers (#273). Clients inside a
    /// container network and clients outside of it reach the same broker under different names; the broker's own
    /// listener on <see cref="Port"/> advertises <see cref="Host"/>. The list is the same on every broker of the
    /// cluster.
    /// </summary>
    public List<ClientListener> Listeners { get; set; } = [];

    /// <summary>The further listeners as this broker registers them in its cluster.</summary>
    public IReadOnlyList<ListenerSpec> AdvertisedListeners()
        => [.. Listeners.Select(l => new ListenerSpec(l.Name, l.HostOf(BrokerId), l.PortOf(BrokerId), SecurityProtocol: 0))];

    /// <summary>
    /// The address a client that came in on <paramref name="listener"/> is told for this broker; <c>null</c> is the
    /// broker's own listener.
    /// </summary>
    public (string Host, int Port) EndpointFor(string? listener)
        => listener is not null && Listeners.Find(l => string.Equals(l.Name, listener, StringComparison.OrdinalIgnoreCase)) is { } further
            ? (further.HostOf(BrokerId), further.PortOf(BrokerId))
            : (Host, Port);

    /// <summary>Kafka's <c>listeners</c>: what the client listeners bind.</summary>
    public string DescribeListeners()
        => string.Join(',', [
            Describe(OwnListenerName, BoundAddress(null), Port),
            .. Listeners.Select(l => Describe(l.Name, BoundAddress(l), l.Port))]);

    /// <summary>Kafka's <c>advertised.listeners</c>: what the clients of each listener are told.</summary>
    public string DescribeAdvertisedListeners()
        => string.Join(',', [
            Describe(OwnListenerName, Host, Port),
            .. Listeners.Select(l => Describe(l.Name, l.HostOf(BrokerId), l.PortOf(BrokerId)))]);

    private const string OwnListenerName = "PLAINTEXT";
    private const string ReplicationListenerName = "REPLICATION";

    /// <summary>The name a broker registers its REST endpoint with in its cluster (#282).</summary>
    public const string HttpListenerName = "HTTP";

    /// <summary>The name a broker registers its gRPC endpoint with, where that is not the one REST is on (#282).</summary>
    public const string GrpcListenerName = "GRPC";

    // Where a listener without an address of its own binds: where the broker's own listener does.
    private string BoundAddress(ClientListener? listener)
        => listener?.BindAddress is { Length: > 0 } address ? address
            : BindAddress is { Length: > 0 } own ? own
            : Host;

    private static string Describe(string name, string host, int port) => $"{name}://{host}:{port}";

    /// <summary>
    /// The address a component inside the broker process connects to the broker's own listener on: the address the
    /// listener binds — <see cref="BindAddress"/>, or <see cref="Host"/> without one — where it names one address,
    /// loopback where it is a wildcard. With the listener bound to an interface address only, a fixed
    /// <c>localhost</c> is refused.
    /// </summary>
    public string LocalListenerAddress()
    {
        var bound = string.IsNullOrEmpty(BindAddress) ? Host : BindAddress;
        var host = System.Net.IPAddress.TryParse(bound, out var address)
            && (address.Equals(System.Net.IPAddress.Any) || address.Equals(System.Net.IPAddress.IPv6Any))
                ? "localhost"
                : bound;
        return host.Contains(':', StringComparison.Ordinal) ? $"[{host}]:{Port}" : $"{host}:{Port}";
    }

    /// <summary>Port for gRPC.</summary>
    [Range(1, 65535)]
    public int GrpcPort { get; set; } = KafkaConstants.Ports.Grpc;

    /// <summary>
    /// Whether the broker's two HTTP endpoints are served over HTTPS, whatever scheme their URLs in the
    /// <c>Kestrel</c> section are written with. When <c>true</c>, the endpoint on <see cref="GrpcPort"/> binds
    /// <c>https://{host}:{GrpcPort}</c> with the host of its URL, and both endpoints use the certificate of <see cref="GrpcCertificatePath"/>,
    /// or the ASP.NET Core development certificate (<c>dotnet dev-certs https --trust</c>) when none is named.
    /// When <c>false</c>, both are cleartext: the endpoint on <see cref="GrpcPort"/> serves REST, health and
    /// metrics over HTTP/1.1 and the second one gRPC over HTTP/2 with prior knowledge. The shipped
    /// <c>appsettings.json</c> sets <c>false</c> and <c>appsettings.Development.json</c> sets <c>true</c>; a
    /// configuration without the setting leaves the <c>Kestrel</c> section as written.
    /// </summary>
    public bool GrpcUseTls { get; set; }

    /// <summary>
    /// Path to a PFX / PEM certificate file used for the HTTPS binding when
    /// <see cref="GrpcUseTls"/> is <c>true</c>. Leave unset in development to use the .NET
    /// dev cert. Required for production deployments that need a trusted certificate chain.
    /// </summary>
    public string? GrpcCertificatePath { get; set; }

    /// <summary>Password for <see cref="GrpcCertificatePath"/>, if any.</summary>
    public string? GrpcCertificatePassword { get; set; }

    /// <summary>
    /// The private key of <see cref="GrpcCertificatePath"/> where both are PEM files, as certbot and cert-manager write
    /// them (<c>tls.crt</c> and <c>tls.key</c> of a Kubernetes TLS secret). Leave unset for a PFX.
    /// </summary>
    public string? GrpcCertificateKeyPath { get; set; }

    /// <inheritdoc/>
    [Required]
    [MinLength(1)]
    public string DataDirectory { get; set; } = "./data";

    /// <summary>Directory the logs are kept in.</summary>
    [Required]
    [MinLength(1)]
    public string LogDirectory { get; set; } = "./logs";

    // Network settings
    /// <inheritdoc/>
    [Range(1, int.MaxValue)]
    public int MaxConnectionsPerIp { get; set; } = 100;

    /// <inheritdoc/>
    [Range(1024, int.MaxValue)]
    public int SocketSendBufferBytes { get; set; } = KafkaConstants.BufferSizes.SocketDefault;

    /// <inheritdoc/>
    [Range(1024, int.MaxValue)]
    public int SocketReceiveBufferBytes { get; set; } = KafkaConstants.BufferSizes.SocketDefault;

    /// <inheritdoc/>
    [Range(1024, int.MaxValue)]
    public int MaxRequestSize { get; set; } = KafkaConstants.BufferSizes.MaxRequest;

    /// <summary>
    /// How large a produced message may be, where the topic has no <c>max.message.bytes</c> of its own (#303): a Kafka
    /// client's record batch as it is sent, or one record of the protocols whose batches the broker writes.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int MessageMaxBytes { get; set; } = MessageSizeLimit.Default;

    /// <summary>
    /// Enable dual-stack socket binding (IPv4 + IPv6).
    /// When true and Host is "localhost", binds to IPv6Any with DualMode enabled.
    /// When false, binds to IPv4 only (127.0.0.1 for localhost).
    /// Defaults to true; on a host without IPv6 that is every interface over IPv4.
    /// </summary>
    public bool EnableDualMode { get; set; } = true;

    // Log settings
    /// <inheritdoc/>
    [Range(1024, long.MaxValue)]
    public long LogSegmentBytes { get; set; } = KafkaConstants.Defaults.MaxSegmentSize;

    /// <summary>How long records are kept, in a topic without a retention of its own; -1 keeps them for good.</summary>
    [Range(-1, int.MaxValue)]
    public int LogRetentionHours { get; set; } = KafkaConstants.Retention.DefaultHours;

    /// <inheritdoc/>
    public long LogRetentionBytes { get; set; } = KafkaConstants.Retention.Unlimited;

    /// <summary>
    /// How far in the past the timestamp of a record a Kafka client produces may be, for a topic without
    /// <c>message.timestamp.before.max.ms</c>. Kafka's <c>log.message.timestamp.before.max.ms</c>; no bound by default,
    /// as there.
    /// </summary>
    [Range(0, long.MaxValue)]
    public long LogMessageTimestampBeforeMaxMs { get; set; } = long.MaxValue;

    /// <summary>
    /// How far in the future it may be, for a topic without <c>message.timestamp.after.max.ms</c>. Kafka's
    /// <c>log.message.timestamp.after.max.ms</c>, which is one hour there since 4.0; no bound by default here.
    /// </summary>
    [Range(0, long.MaxValue)]
    public long LogMessageTimestampAfterMaxMs { get; set; } = long.MaxValue;

    /// <summary>
    /// Storage engine name: "file" (persistent disk storage), "memory" (in-memory, ephemeral), etc.
    /// See <see cref="Kuestenlogik.Surgewave.Core.Storage.StorageEngines"/> for well-known engine names.
    /// </summary>
    public string StorageEngine { get; set; } = StorageEngines.File;

    // Topic defaults
    /// <inheritdoc/>
    public bool AutoCreateTopics { get; set; } = true;

    /// <inheritdoc/>
    [Range(1, short.MaxValue)]
    public short DefaultReplicationFactor { get; set; } = 1;

    /// <inheritdoc/>
    [Range(1, int.MaxValue)]
    public int DefaultNumPartitions { get; set; } = 1;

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

    /// <summary>
    /// The most partitions one CreateTopics request may create, all its topics together; a request over it
    /// fails with POLICY_VIOLATION. Kafka's controller.max.records.per.batch default, which bounds the same.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int MaxPartitionsPerCreateTopicsRequest { get; set; } = 10_000;

    // Producer defaults (sent to clients via metadata)
    /// <summary>
    /// Default producer batch size in bytes (Kafka-compatible).
    /// Clients can override. Default: 16384 (16KB, Kafka default)
    /// </summary>
    public int ProducerBatchSizeBytes { get; set; } = 16384;

    /// <summary>
    /// Default producer linger time in milliseconds.
    /// How long to wait for more messages before sending a batch.
    /// Default: 5ms (slightly higher than Kafka's 0 for better throughput)
    /// </summary>
    public int ProducerLingerMs { get; set; } = 5;

    /// <summary>
    /// Maximum producer batch size in messages.
    /// Default: 10000 (limits memory usage per batch)
    /// </summary>
    public int ProducerMaxBatchMessages { get; set; } = 10000;

    // Native protocol settings
    /// <summary>Whether the native protocol may compress its payloads.</summary>
    public bool NativeProtocolCompressionEnabled { get; set; } = true;

    /// <summary>
    /// Maximum number of active push subscriptions per native protocol connection.
    /// Default: 100.
    /// </summary>
    public int MaxStreamingSubscriptionsPerConnection { get; set; } = 100;

    /// <summary>
    /// Pipeline depth for native protocol request pipelining.
    /// Allows reading ahead while processing the current request.
    /// Higher values trade memory for throughput on busy connections.
    /// </summary>
    public int NativeProtocolPipelineDepth { get; set; } = 16;

    /// <summary>
    /// Pipeline depth for Kafka protocol request pipelining.
    /// Allows reading ahead while processing the current request.
    /// Sequential processing maintains partition ordering guarantees.
    /// </summary>
    public int KafkaPipelineDepth { get; set; } = 8;

    // SIMD batch threshold: -1 = disabled (scalar), 0 = auto (always SIMD), >0 = min batch size
    /// <summary>
    /// How many numbers are worth swapping with SIMD: -1 for never, 0 for always, more for at least that many.
    /// </summary>
    public int SimdBatchThreshold { get; set; } = 4;

    // Channel pipeline settings (for high-throughput mode)
    /// <summary>Meant to switch the write pipeline on; the broker does not read it at present.</summary>
    public bool UseChannelPipeline { get; set; } = true;

    /// <summary>
    /// Meant for the number of write workers, 0 for twice the processors; only the auto-tuner reads it at present.
    /// </summary>
    public int ChannelWriteWorkers { get; set; } = 0; // 0 = auto (2x processor count, min 8)

    /// <summary>Meant for the number of read workers; the broker does not read it at present.</summary>
    public int ChannelReadWorkers { get; set; } = 8;

    /// <summary>Meant for the size of the write buffer; only the auto-tuner reads it at present.</summary>
    public int ChannelWriteBufferSize { get; set; } = 10000;

    /// <summary>Meant for the number of records written at once; the broker does not read it at present.</summary>
    public int ChannelWriteBatchSize { get; set; } = 100; // Batch size for high throughput

    /// <summary>Meant for the milliseconds to wait for more records; the broker does not read it at present.</summary>
    public int ChannelWriteBatchDelayMs { get; set; } = 10;

    // Shutdown settings
    /// <summary>Seconds the broker may take to stop.</summary>
    public int ShutdownTimeoutSeconds { get; set; } = KafkaConstants.Timeouts.ShutdownTimeoutSeconds;

    // Replication settings
    /// <summary>Port other brokers reach this one at.</summary>
    [Range(1, 65535)]
    public int ReplicationPort { get; set; } = KafkaConstants.Ports.Replication;

    /// <summary>
    /// The address the replication listener binds: an IP address. Unset, it binds every IPv4 interface, which is
    /// what a broker of a cluster on several hosts needs. <c>127.0.0.1</c> keeps a broker whose peers all run on
    /// its own host off the network.
    /// </summary>
    public string? ReplicationBindAddress { get; set; }

    /// <summary>
    /// Transport protocol for inter-broker traffic (Raft RPC, partition
    /// replication, geo-replication). Allowed: "tcp" (default) or "quic".
    /// QUIC requires msquic on all brokers.
    /// </summary>
    [RegularExpression("^(tcp|quic)$",
        ErrorMessage = "InterBrokerTransport must be 'tcp' or 'quic'.")]
    public string InterBrokerTransport { get; set; } = "tcp";

    /// <summary>
    /// Path to this broker's PKCS#12 (.pfx) certificate for QUIC peer mTLS.
    /// Must be signed by <see cref="InterBrokerCaCertificatePath"/>. When unset,
    /// Surgewave generates a self-signed dev cert (requires TrustAllCertificates).
    /// </summary>
    public string InterBrokerCertificatePath { get; set; } = "";

    /// <summary>Password for the PKCS#12 broker certificate.</summary>
    public string InterBrokerCertificatePassword { get; set; } = "";

    /// <summary>
    /// Path to the shared cluster CA certificate that every broker trusts.
    /// Setting this together with <see cref="InterBrokerCertificatePath"/>
    /// enables mutual TLS on QUIC peer connections.
    /// </summary>
    public string InterBrokerCaCertificatePath { get; set; } = "";

    /// <inheritdoc/>
    [Range(1, int.MaxValue)]
    public int MinInSyncReplicas { get; set; } = 1;

    /// <inheritdoc/>
    [Range(1, int.MaxValue)]
    public int ReplicaLagTimeMaxMs { get; set; } = KafkaConstants.Timeouts.ReplicaLagTimeMaxMs;

    /// <inheritdoc/>
    [Range(0, long.MaxValue)]
    public long ReplicaLagMaxMessages { get; set; } = 10000;

    /// <inheritdoc/>
    public int ReplicaFetchMaxBytes { get; set; } = KafkaConstants.BufferSizes.FetchDefault;

    /// <inheritdoc/>
    public int ReplicaFetchWaitMaxMs { get; set; } = KafkaConstants.Timeouts.FetchMaxWaitMs;

    // Cluster settings (comma-separated list of broker endpoints)
    /// <summary>Addresses of the brokers of the cluster, separated by commas; empty for a broker on its own.</summary>
    public string ClusterNodes { get; set; } = "";

    /// <inheritdoc/>
    public string? Rack { get; set; }

    /// <inheritdoc/>
    public string? ClusterId { get; set; }

    private Func<string?>? _clusterIdentity;

    /// <summary>
    /// Sets where <see cref="ResolvedClusterId"/> comes from: the broker's cluster identity, which knows the id its
    /// cluster wrote to the metadata log (#203).
    /// </summary>
    public void UseClusterIdentity(Func<string?> clusterIdentity) => _clusterIdentity = clusterIdentity;

    /// <inheritdoc />
    /// <remarks>
    /// The cluster's one id, as the broker's cluster identity knows it: configured, or written once to the metadata
    /// log and adopted by every broker (#203). Without an identity, the configured id.
    /// </remarks>
    public string? ResolvedClusterId => _clusterIdentity is null ? ClusterId : _clusterIdentity();

    // Controller settings
    /// <inheritdoc/>
    public bool AllowAutoLeaderRebalance { get; set; } = true;

    /// <inheritdoc/>
    public int LeaderImbalanceCheckIntervalSeconds { get; set; } = KafkaConstants.Timeouts.LeaderImbalanceCheckSeconds;

    /// <inheritdoc/>
    public int ControlledShutdownMaxRetries { get; set; } = 3;

    // Heartbeat settings (Phase 1: Failure Detection)
    /// <summary>Milliseconds between two heartbeats to the other brokers.</summary>
    [Range(1, int.MaxValue)]
    public int HeartbeatIntervalMs { get; set; } = KafkaConstants.Timeouts.HeartbeatIntervalMs;

    /// <summary>Milliseconds after which a broker that does not answer counts as failed.</summary>
    [Range(1, int.MaxValue)]
    public int HeartbeatTimeoutMs { get; set; } = KafkaConstants.Timeouts.HeartbeatTimeoutMs;

    /// <summary>How many heartbeats in a row may fail before a broker counts as failed.</summary>
    [Range(1, int.MaxValue)]
    public int MaxHeartbeatFailures { get; set; } = 3;

    /// <summary>
    /// How long the controller goes without a broker's heartbeat before it fences the broker — Kafka's
    /// <c>broker.session.timeout.ms</c>. At least <see cref="HeartbeatIntervalMs"/> plus the ten seconds a
    /// heartbeat's request is given: below that a broker is fenced for a heartbeat that was merely slow.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int BrokerSessionTimeoutMs { get; set; } = 20000;

    /// <summary>
    /// The shortest time a fenced broker stays fenced before a heartbeat unfences it, so a broker on a marginal
    /// link does not cross the line with every heartbeat. Less than <see cref="BrokerSessionTimeoutMs"/>.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int BrokerMinFencedDwellMs { get; set; } = 6000;

    /// <summary>
    /// How long a broker that starts may take to catch up with the metadata log and be registered by the controller
    /// before it gives up and exits with code 1 — Kafka's <c>initial.broker.registration.timeout.ms</c>, which is a
    /// minute there. 0, the default, waits for as long as it takes: every broker that waits for a quorum here may be
    /// one of its voters, and one that exits is missing from it.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int InitialBrokerRegistrationTimeoutMs { get; set; }

    // Raft consensus settings (Phase 2: Controller Election)
    /// <summary>
    /// The directory of the Raft metadata log. Unset, it is <c>&lt;DataDirectory&gt;/raft</c>: a broker started
    /// on a fresh data directory starts a fresh metadata log, and two brokers from the same working directory do
    /// not share one. It used to default to ./data/raft regardless of DataDirectory (#196).
    /// </summary>
    public string? RaftDataDirectory { get; set; }

    /// <summary>The Raft metadata log directory in effect: <see cref="RaftDataDirectory"/>, or DataDirectory/raft.</summary>
    public string ResolvedRaftDataDirectory =>
        string.IsNullOrEmpty(RaftDataDirectory) ? Path.Combine(DataDirectory, "raft") : RaftDataDirectory;

    /// <summary>Least time without a leader before a broker asks for votes, in milliseconds.</summary>
    public int RaftElectionTimeoutMinMs { get; set; } = KafkaConstants.Raft.ElectionTimeoutMinMs;

    /// <summary>Longest time without a leader before a broker asks for votes, in milliseconds.</summary>
    public int RaftElectionTimeoutMaxMs { get; set; } = KafkaConstants.Raft.ElectionTimeoutMaxMs;

    /// <summary>Milliseconds between two heartbeats of the metadata log's leader.</summary>
    public int RaftHeartbeatIntervalMs { get; set; } = KafkaConstants.Raft.HeartbeatIntervalMs;

    /// <summary>Seconds to wait for the other voters at the start.</summary>
    public int RaftPeerDiscoveryTimeoutSeconds { get; set; } = 30;

    /// <summary>How long a controller that reaches no majority of the voters stays in office.</summary>
    [Range(1, int.MaxValue)]
    public int RaftIsolationTimeoutMs { get; set; } = 10000;

    /// <summary>How long a change of the voters may take where the request names no time of its own (#341).</summary>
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
    /// What this node does — Kafka's <c>process.roles</c>: <c>broker</c>, <c>controller</c>,
    /// or both (#168). Both by default, which is combined mode.
    /// </summary>
    public string ProcessRoles { get; set; } = "broker,controller";

    /// <summary>
    /// The nodes that vote on metadata — Kafka's <c>controller.quorum.voters</c>, as
    /// <c>id@host:port</c> entries separated by commas (#168). Empty means every broker votes.
    /// </summary>
    public string ControllerQuorumVoters { get; set; } = "";

    // Partition reassignment settings (Phase 4)
    /// <summary>Bytes per second moving partitions may take.</summary>
    public long ReassignmentThrottleBytesPerSec { get; set; } = 50_000_000; // 50 MB/s

    /// <summary>How many partitions are moved at once.</summary>
    public int ReassignmentMaxConcurrent { get; set; } = 5;

    // Auto-rebalancing settings (Phase 5)
    /// <summary>Whether the cluster is balanced by itself.</summary>
    public bool AutoRebalanceEnabled { get; set; } = true;

    /// <summary>Seconds between two looks at the balance.</summary>
    [Range(1, int.MaxValue)]
    public int RebalanceCheckIntervalSeconds { get; set; } = 300;

    /// <summary>Share by which brokers may differ before the cluster is balanced.</summary>
    [Range(0.0, 1.0)]
    public double RebalanceImbalanceThreshold { get; set; } = 0.1; // 10%

    // Transaction settings
    /// <summary>Settings for transactions.</summary>
    public TransactionConfig Transactions { get; set; } = new();

    // Quota settings
    /// <summary>Settings for quotas.</summary>
    public QuotaConfig Quotas { get; set; } = new();

    // Delegation token settings
    /// <summary>Settings for delegation tokens.</summary>
    public DelegationTokenConfig DelegationTokens { get; set; } = new();

    // Security settings
    /// <summary>Settings for security: who may connect, how, and what they may do.</summary>
    public SecurityConfig Security { get; set; } = new();

    // Tiered storage settings
    /// <summary>Settings for keeping old segments in cheaper storage.</summary>
    public TieredStorageConfig TieredStorage { get; set; } = new();

    // Schema Registry settings
    /// <summary>Settings for the schema registry.</summary>
    public SchemaRegistryConfig SchemaRegistry { get; set; } = new();

    // Shared memory transport settings
    /// <summary>Settings for connections over shared memory.</summary>
    public SharedMemoryBrokerConfig SharedMemory { get; set; } = new();

    // Kafka Connect settings
    /// <summary>Settings for running connectors.</summary>
    public ConnectConfig Connect { get; set; } = new();

    // Kafka wire-protocol surface (listener acceptance, handler array, dispatcher)
    /// <summary>Settings for the Kafka protocol.</summary>
    public KafkaConfig Kafka { get; set; } = new();

    // GC/Performance settings
    /// <summary>Settings for the garbage collector.</summary>
    public GcConfig Gc { get; set; } = new();

    // Audit logging settings
    /// <summary>Settings for recording who did what.</summary>
    public AuditConfig Audit { get; set; } = new();

    // Client telemetry settings (KIP-714).
    /// <summary>Settings for the metrics clients send.</summary>
    public ClientTelemetryConfig Telemetry { get; set; } = new();

    // Data integrity settings
    /// <summary>Settings for checking the logs.</summary>
    public DataIntegrityConfig DataIntegrity { get; set; } = new();

    // Delayed delivery settings
    /// <summary>Settings for records that are delivered later.</summary>
    public DeliveryDelayConfig DelayDelivery { get; set; } = new();

    // TTL settings
    /// <summary>Settings for records that expire.</summary>
    public TtlConfig Ttl { get; set; } = new();

    // Broker-level DLQ settings
    /// <summary>Settings for dead letter topics.</summary>
    public DlqManagerConfig BrokerDlq { get; set; } = new();

    // Deduplication settings
    /// <summary>Settings for leaving out records that come twice.</summary>
    public DeduplicationConfig Deduplication { get; set; } = new();

    // GraphQL API settings
    /// <summary>Settings for GraphQL.</summary>
    public GraphQLConfig GraphQL { get; set; } = new();

    // WASM plugin settings
    /// <summary>Settings for WebAssembly plugins.</summary>
    public WasmPluginConfig Wasm { get; set; } = new();

    // Bandwidth quota settings (per-client/user bandwidth throttling)
    /// <summary>Settings for how many bytes clients and users may move.</summary>
    public BandwidthQuotaConfig BandwidthQuota { get; set; } = new();

    // Schema evolution settings
    /// <summary>Settings for what new schemas must stay compatible with.</summary>
    public SchemaEvolutionConfig SchemaEvolution { get; set; } = new();

    // Schema migration settings (zero-downtime schema migration)
    /// <summary>Settings for moving a topic to a new schema while it is used.</summary>
    public SchemaMigrationConfig SchemaMigration { get; set; } = new();

    // Schema linking settings (cross-cluster schema synchronization)
    /// <summary>Settings for keeping schemas the same in several clusters.</summary>
    public SchemaLinkingConfig SchemaLinking { get; set; } = new();

    // Cross-topic transaction settings
    /// <summary>Settings for transactions over several topics.</summary>
    public Transactions.CrossTopicTransactionConfig CrossTopicTransactions { get; set; } = new();

    // Auto-tuning settings
    /// <summary>Settings for the broker's tuning of itself.</summary>
    public AutoTuning.AutoTuningConfig AutoTuning { get; set; } = new();

    // Cruise Control (auto-balance) settings
    /// <summary>Settings for the balance of the cluster.</summary>
    public CruiseControl.CruiseControlConfig CruiseControl { get; set; } = new();

    // Geo-replication settings

    /// <summary>
    /// Enable broker-native geo-replication (cluster linking).
    /// </summary>
    public bool GeoReplicationEnabled { get; set; } = false;

    /// <summary>
    /// Cluster link configurations for geo-replication.
    /// </summary>
    public ClusterLinkConfig[]? ClusterLinks { get; set; }

    // Active-active multi-DC replication settings

    /// <summary>
    /// Enable active-active multi-datacenter replication with conflict resolution.
    /// This is separate from one-way geo-replication (cluster linking) above.
    /// </summary>
    public bool ActiveReplicationEnabled { get; set; } = false;

    // Enterprise plugin: Kuestenlogik.Surgewave.Replication
    // /// <summary>
    // /// Configuration for active-active multi-DC replication.
    // /// Only used when <see cref="ActiveReplicationEnabled"/> is <c>true</c>.
    // /// </summary>
    // public Replication.GeoReplicationConfig? ActiveReplication { get; set; }

    /// <inheritdoc />
    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>(ConfigValidator.ValidateDataAnnotations(this));

        // Cross-property: all broker-exposed ports must be distinct
        if (Port == GrpcPort)
            errors.Add($"{nameof(Port)} and {nameof(GrpcPort)} must be different (both {Port}).");
        if (Port == ReplicationPort)
            errors.Add($"{nameof(Port)} and {nameof(ReplicationPort)} must be different (both {Port}).");
        if (GrpcPort == ReplicationPort)
            errors.Add($"{nameof(GrpcPort)} and {nameof(ReplicationPort)} must be different (both {GrpcPort}).");

        // The client listener binds an address, never a name. A name in Host is what a container or a pod is known
        // by, and it then says separately what to bind.
        if (string.IsNullOrEmpty(BindAddress))
        {
            if (!string.IsNullOrEmpty(Host)
                && !Host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
                && !System.Net.IPAddress.TryParse(Host, out _))
            {
                errors.Add(
                    $"{nameof(Host)} '{Host}' is a name and {nameof(BindAddress)} is empty. The client listener binds "
                    + $"an address: set {nameof(BindAddress)} to it (0.0.0.0 for every interface) and keep {nameof(Host)} "
                    + "as the name clients and the other brokers are told.");
            }
        }
        else if (!System.Net.IPAddress.TryParse(BindAddress, out _))
        {
            errors.Add($"{nameof(BindAddress)} '{BindAddress}' is not an IP address.");
        }

        ValidateListeners(errors);

        if (!string.IsNullOrEmpty(ReplicationBindAddress) && !System.Net.IPAddress.TryParse(ReplicationBindAddress, out _))
            errors.Add($"{nameof(ReplicationBindAddress)} '{ReplicationBindAddress}' is not an IP address.");

        // TLS cert configuration: when a path is supplied, the file must exist. A missing
        // cert path with GrpcUseTls=true is allowed (falls back to the .NET dev cert),
        // but a path that points at nothing is almost certainly a config mistake.
        if (!string.IsNullOrEmpty(GrpcCertificatePath) && !System.IO.File.Exists(GrpcCertificatePath))
            errors.Add($"{nameof(GrpcCertificatePath)} '{GrpcCertificatePath}' does not exist.");
        if (!string.IsNullOrEmpty(GrpcCertificateKeyPath) && !System.IO.File.Exists(GrpcCertificateKeyPath))
            errors.Add($"{nameof(GrpcCertificateKeyPath)} '{GrpcCertificateKeyPath}' does not exist.");
        if (!GrpcUseTls && !string.IsNullOrEmpty(GrpcCertificatePath))
            errors.Add($"{nameof(GrpcCertificatePath)} is set but {nameof(GrpcUseTls)} is false; either enable TLS or unset the cert path.");

        if (BrokerMinFencedDwellMs >= BrokerSessionTimeoutMs)
        {
            errors.Add($"{nameof(BrokerMinFencedDwellMs)} ({BrokerMinFencedDwellMs}ms) must be less than " +
                       $"{nameof(BrokerSessionTimeoutMs)} ({BrokerSessionTimeoutMs}ms).");
        }

        // Heartbeat timeout must leave room for at least one heartbeat interval
        if (HeartbeatTimeoutMs <= HeartbeatIntervalMs)
        {
            errors.Add($"{nameof(HeartbeatTimeoutMs)} must be greater than " +
                       $"{nameof(HeartbeatIntervalMs)} ({HeartbeatIntervalMs}ms).");
        }

        // Raft election timeout range must be valid
        if (RaftElectionTimeoutMinMs >= RaftElectionTimeoutMaxMs)
        {
            errors.Add($"{nameof(RaftElectionTimeoutMinMs)} ({RaftElectionTimeoutMinMs}ms) must be " +
                       $"strictly less than {nameof(RaftElectionTimeoutMaxMs)} ({RaftElectionTimeoutMaxMs}ms).");
        }

        // MinInSyncReplicas must not exceed DefaultReplicationFactor
        if (MinInSyncReplicas > DefaultReplicationFactor)
        {
            errors.Add($"{nameof(MinInSyncReplicas)} ({MinInSyncReplicas}) must not exceed " +
                       $"{nameof(DefaultReplicationFactor)} ({DefaultReplicationFactor}).");
        }

        // KIP-1161 — stricter LIST-type config validation. The four
        // string-array configs Surgewave exposes (SaslMechanisms, Users,
        // SuperUsers, AllowedAlgorithms) must not contain null/blank
        // entries; duplicates are deduplicated in-place with the dropped
        // count surfaced as a warning-shaped error (Kafka logs a warning
        // and proceeds; Surgewave routes it through the same validation
        // channel so admins can't miss it on startup).
        ValidateListConfig(nameof(Security.SaslMechanisms), Security.SaslMechanisms, errors, StringComparer.OrdinalIgnoreCase, deduplicateInPlace: true, value => Security.SaslMechanisms = value);
        ValidateListConfig(nameof(Security.Users), Security.Users, errors, StringComparer.Ordinal, deduplicateInPlace: true, value => Security.Users = value);
        ValidateListConfig(nameof(Security.SuperUsers), Security.SuperUsers, errors, StringComparer.Ordinal, deduplicateInPlace: true, value => Security.SuperUsers = value);
        ValidateListConfig(nameof(Security.OAuth2.AllowedAlgorithms), Security.OAuth2.AllowedAlgorithms, errors, StringComparer.OrdinalIgnoreCase, deduplicateInPlace: true, value => Security.OAuth2.AllowedAlgorithms = value);

        return errors;
    }

    /// <summary>
    /// KIP-1161 — generic LIST-type validator. Rejects null/blank entries
    /// outright, deduplicates the array in-place (case-folded per the
    /// supplied comparer) and emits a single "warning-shaped" error per
    /// list with the dropped count so admins notice on startup.
    /// </summary>
    private void ValidateListeners(List<string> errors)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase) 
        {
            OwnListenerName, ReplicationListenerName, HttpListenerName, GrpcListenerName,
        };
        var ports = new Dictionary<int, string>
        {
            [Port] = nameof(Port),
            [GrpcPort] = nameof(GrpcPort),
            [ReplicationPort] = nameof(ReplicationPort),
        };
        for (var i = 0; i < Listeners.Count; i++)
        {
            var listener = Listeners[i];
            var at = $"{nameof(Listeners)}[{i}]";
            if (string.IsNullOrWhiteSpace(listener.Name))
                errors.Add($"{at} has no {nameof(ClientListener.Name)}.");
            else if (!names.Add(listener.Name))
                errors.Add($"{at}: the name '{listener.Name}' is taken. {OwnListenerName} is the broker's own client listener, {ReplicationListenerName} the one for the other brokers, {HttpListenerName} and {GrpcListenerName} its HTTP endpoints.");

            if (listener.Port is < 1 or > 65535)
                errors.Add($"{at}: {nameof(ClientListener.Port)} {listener.Port} is not a port.");
            else if (!ports.TryAdd(listener.Port, at))
                errors.Add($"{at}: port {listener.Port} is the one of {ports[listener.Port]}.");

            if (!string.IsNullOrEmpty(listener.BindAddress) && !System.Net.IPAddress.TryParse(listener.BindAddress, out _))
                errors.Add($"{at}: {nameof(ClientListener.BindAddress)} '{listener.BindAddress}' is not an IP address.");

            // Clients would be sent to an empty name, which is what the listener is there to prevent.
            if (string.IsNullOrWhiteSpace(listener.HostOf(BrokerId)))
                errors.Add($"{at} names no {nameof(ClientListener.AdvertisedHost)} for broker {BrokerId}.");
            if (listener.PortOf(BrokerId) is < 1 or > 65535)
                errors.Add($"{at}: the advertised port {listener.PortOf(BrokerId)} of broker {BrokerId} is not a port.");
        }
    }

    private static void ValidateListConfig(
        string propertyName,
        string[] current,
        List<string> errors,
        StringComparer comparer,
        bool deduplicateInPlace,
        Action<string[]> writeBack)
    {
        for (int i = 0; i < current.Length; i++)
        {
            if (string.IsNullOrWhiteSpace(current[i]))
            {
                errors.Add($"{propertyName} contains a null or blank entry at index {i}; LIST-type configs reject null entries (KIP-1161).");
                return;
            }
        }

        if (!deduplicateInPlace) return;

        var seen = new HashSet<string>(comparer);
        var deduped = new List<string>(current.Length);
        int duplicates = 0;
        foreach (var entry in current)
        {
            if (seen.Add(entry)) deduped.Add(entry);
            else duplicates++;
        }
        if (duplicates > 0)
        {
            writeBack(deduped.ToArray());
            errors.Add($"{propertyName} contained {duplicates} duplicate entry(s); LIST-type configs deduplicate (KIP-1161). Surviving values: [{string.Join(", ", deduped)}].");
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // Coordinator-internal buffer pools (KIP-1196)
    // ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// KIP-1196 — maximum buffer size (in bytes) that the
    /// <c>ConsumerGroupCoordinator</c> / <c>ConsumerGroupV2Coordinator</c> /
    /// <c>TransactionCoordinator</c> retain for reuse across writes. Upstream
    /// Kafka maps this 1:1 to <c>group.coordinator.cached.buffer.max.bytes</c>
    /// with a default of 1 MiB + 12-byte log-record overhead and a lower
    /// bound of 512 KiB.
    ///
    /// Captured as config today so admins can tune from the outside; the
    /// actual buffer-reuse pool inside the coordinators is a documented
    /// follow-up (Surgewave allocates per-write today, which is fine for
    /// the current throughput envelope but loses a few % at sustained
    /// high-rate group-metadata churn).
    /// </summary>
    [Range(524288, int.MaxValue)]
    public int GroupCoordinatorCachedBufferMaxBytes { get; set; } = 1024 * 1024 + 12;

    /// <summary>
    /// KIP-1196 — same as <see cref="GroupCoordinatorCachedBufferMaxBytes"/>
    /// but for the <c>ShareGroupCoordinator</c>. Maps to
    /// <c>share.coordinator.cached.buffer.max.bytes</c> upstream. Default
    /// matches the consumer-group coordinator (1 MiB + 12-byte overhead).
    /// </summary>
    [Range(524288, int.MaxValue)]
    public int ShareCoordinatorCachedBufferMaxBytes { get; set; } = 1024 * 1024 + 12;

    // ─────────────────────────────────────────────────────────────────────
    // Coordinator background threads + assignment intervals (KIP-1263)
    // ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// KIP-1263 — size of the group coordinator's background thread pool
    /// used for regex-subscription updates. Upstream Kafka:
    /// <c>group.coordinator.background.threads</c>, default 2,
    /// lower bound 1. Prior to KIP-1263 this was hard-wired to a single
    /// thread.
    ///
    /// Captured as config today; Surgewave's regex-subscription path runs
    /// inline on the heartbeat thread, so the pool isn't wired yet. The
    /// follow-up is a `BackgroundWorkScheduler` that fans regex resolution
    /// out to <see cref="GroupCoordinatorBackgroundThreads"/> workers.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int GroupCoordinatorBackgroundThreads { get; set; } = 2;

    /// <summary>
    /// Kafka's <c>group.initial.rebalance.delay.ms</c> (#286): how long the first members of a group without any are
    /// waited for, so consumers started together share the first assignment. Classic protocol over Kafka only; 0 for
    /// no wait.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int GroupInitialRebalanceDelayMs { get; set; } = 3000;

    /// <summary>
    /// KIP-1263 — interval between assignment recomputes for a consumer
    /// group. Upstream: <c>group.consumer.assignment.interval.ms</c>,
    /// default 1000 ms, lower bound 0. Prior to this KIP the effective
    /// interval was 0 ms — the assignor ran on every heartbeat that
    /// changed membership, which caused thrash during high-churn rebalance
    /// storms.
    ///
    /// Captured as config; the `TargetAssignmentComputer` already only
    /// runs when membership/subscription changed materially (Surgewave is
    /// less prone to the upstream thrash pattern), so the additional
    /// time-based gate is a documented follow-up rather than a critical
    /// gap.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int ConsumerGroupAssignmentIntervalMs { get; set; } = 1000;

    /// <summary>
    /// KIP-1263 — same as <see cref="ConsumerGroupAssignmentIntervalMs"/>
    /// but for share groups. Maps to <c>group.share.assignment.interval.ms</c>
    /// upstream. Default 1000 ms.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int ShareGroupAssignmentIntervalMs { get; set; } = 1000;

    /// <summary>
    /// How long a share-group member holds a record it fetched before the record goes back to the group (#228). Maps
    /// to <c>group.share.record.lock.duration.ms</c> upstream. Default 30 s.
    /// </summary>
    [Range(1000, int.MaxValue)]
    public int ShareRecordLockDurationMs { get; set; } = 30_000;

    /// <summary>
    /// How often a record of a share group is delivered before it is archived, for a group that set no
    /// <c>share.delivery.count.limit</c> of its own (#229). Maps to <c>group.share.delivery.count.limit</c> upstream.
    /// Default 5, between 2 and 10.
    /// </summary>
    [Range(2, 10)]
    public int ShareDeliveryCountLimit { get; set; } = 5;

    /// <summary>
    /// How many records of a share partition may be locked at once, for a group that set no
    /// <c>share.partition.max.record.locks</c> of its own (#229). Maps to <c>group.share.partition.max.record.locks</c>
    /// upstream. Default 2000, between 100 and 10000.
    /// </summary>
    [Range(100, 10_000)]
    public int SharePartitionMaxRecordLocks { get; set; } = 2000;

    /// <summary>
    /// Whether a share-group member may renew the lock on a record it holds, for a group that set no
    /// <c>share.renew.acknowledge.enable</c> of its own (#229). Default true.
    /// </summary>
    public bool ShareRenewAcknowledgeEnable { get; set; } = true;

    /// <summary>
    /// Whether a share group's dead letter topic is created when it does not exist (KIP-1191, #193). Maps to
    /// <c>errors.deadletterqueue.auto.create.topics.enable</c> upstream. Default false.
    /// </summary>
    public bool ShareDeadLetterAutoCreateTopics { get; set; }

    /// <summary>
    /// What the name of a share group's dead letter topic must begin with; empty for any name (KIP-1191, #193). Maps to
    /// <c>errors.deadletterqueue.topic.name.prefix</c> upstream. Default <c>dlq.</c>.
    /// </summary>
    public string ShareDeadLetterTopicPrefix { get; set; } = "dlq.";

    /// <summary>
    /// KIP-1263 — same as <see cref="ConsumerGroupAssignmentIntervalMs"/>
    /// but for streams groups. Maps to <c>group.streams.assignment.interval.ms</c>
    /// upstream. Default 1000 ms.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int StreamsGroupAssignmentIntervalMs { get; set; } = 1000;

    /// <summary>
    /// How long a member of a streams group (KIP-1071) may stay silent before its tasks go to others. Maps to
    /// <c>group.streams.session.timeout.ms</c> upstream. Default 45 seconds.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int StreamsGroupSessionTimeoutMs { get; set; } = 45_000;

    /// <summary>
    /// How often a member of a streams group is to send a heartbeat. Maps to <c>group.streams.heartbeat.interval.ms</c>
    /// upstream. Default 5 seconds.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int StreamsGroupHeartbeatIntervalMs { get; set; } = 5000;

    /// <summary>
    /// How many copies of each stateful task's state a streams group keeps on other instances. Maps to
    /// <c>group.streams.num.standby.replicas</c> upstream. Default 0.
    /// </summary>
    [Range(0, int.MaxValue)]
    public int StreamsGroupNumStandbyReplicas { get; set; }

    /// <summary>
    /// The client tags (<c>client.tag.*</c> of a Streams application) whose values standby tasks are spread over. Maps
    /// to <c>group.streams.rack.aware.assignment.tags</c> upstream. Default none.
    /// </summary>
    public List<string> StreamsGroupRackAwareAssignmentTags { get; set; } = [];

    // ─────────────────────────────────────────────────────────────────────
    // IBrokerConfigView flattened members (#59 b4-tier2)
    // ─────────────────────────────────────────────────────────────────────
    // Explicit interface implementations so the nested Security.* / Quotas.*
    // reads the Kafka config handler needs stay off BrokerConfig's public
    // surface. The direct scalar members are satisfied implicitly by the
    // public getters above.

    bool IBrokerConfigView.SaslEnabled => Security.SaslEnabled;
    bool IBrokerConfigView.AllowAnonymous => Security.AllowAnonymous;
    IReadOnlyList<string> IBrokerConfigView.SaslMechanisms => Security.SaslMechanisms;
    string? IBrokerConfigView.AclFile => Security.AclFile;
    long IBrokerConfigView.ProducerQuotaBytesPerSecond => Quotas.ProducerBytesPerSecond;
    long IBrokerConfigView.ConsumerQuotaBytesPerSecond => Quotas.ConsumerBytesPerSecond;
    bool IBrokerConfigView.TtlEnabled => Ttl.Enabled;
    long IBrokerConfigView.DefaultTtlMs => Ttl.DefaultTtlMs;
    bool IBrokerConfigView.DeduplicationEnabled => Deduplication.Enabled;
    bool IBrokerConfigView.DelayDeliveryEnabled => DelayDelivery.Enabled;
}

/// <summary>
/// Garbage collection and memory configuration for low latency
/// </summary>
public sealed class GcConfig
{
    /// <summary>
    /// GC latency mode. Options:
    /// - Interactive (default): Normal interactive application
    /// - LowLatency: Aggressive latency reduction, may increase memory
    /// - SustainedLowLatency: Extended low latency mode (recommended for brokers)
    /// - NoGCRegion: Manual control - not recommended for general use
    /// </summary>
    public string LatencyMode { get; set; } = "SustainedLowLatency";

    /// <summary>
    /// Enable large object heap compaction on full GC.
    /// Can reduce memory fragmentation at cost of occasional longer pauses.
    /// </summary>
    public bool CompactLargeObjectHeap { get; set; } = false;

    /// <summary>
    /// Force GC collection after this many megabytes of allocation (0 = disabled).
    /// Useful for preventing unexpected large GC pauses by triggering smaller collections more often.
    /// </summary>
    public int ForceGcAfterMb { get; set; } = 0;
}

/// <summary>
/// Configuration for shared memory transport on the broker
/// </summary>
public sealed class SharedMemoryBrokerConfig
{
    /// <summary>
    /// Enable shared memory transport for same-machine clients.
    /// When enabled, clients can connect via shared memory for sub-microsecond latency.
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// Base path for shared memory files.
    /// If null, uses platform-specific defaults:
    /// - Linux: /dev/shm/surgewave-broker-{port}
    /// - Windows: Global\surgewave-broker-{port}
    /// - macOS: /tmp/surgewave-broker-{port}
    /// </summary>
    public string? BasePath { get; set; }

    /// <summary>
    /// Ring buffer capacity in bytes. Must be a power of 2.
    /// Default: 16MB. Higher values reduce contention for high-throughput workloads.
    /// </summary>
    public int RingBufferCapacity { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// Polling strategy for reading messages from the ring buffer.
    /// Options: BusySpin (lowest latency, high CPU), Sleep (low CPU, higher latency),
    /// Adaptive (spin when active, sleep when idle).
    /// </summary>
    public string PollingStrategy { get; set; } = "Adaptive";

    /// <summary>
    /// Number of busy-spin iterations before yielding.
    /// Only applies when PollingStrategy is BusySpin or Adaptive.
    /// </summary>
    public int SpinCount { get; set; } = 100;

    /// <summary>
    /// Delay between polls when idle (microseconds).
    /// Only applies when PollingStrategy is Sleep or Adaptive.
    /// </summary>
    public int IdleSleepMicroseconds { get; set; } = 1;

    /// <summary>
    /// Maximum number of concurrent shared memory clients.
    /// Set to 0 for unlimited (bounded by system resources).
    /// Default: 100.
    /// </summary>
    public int MaxClients { get; set; } = 100;

    /// <summary>
    /// Interval in milliseconds to scan for new shared memory client connections.
    /// Default: 100ms.
    /// </summary>
    public int ClientScanIntervalMs { get; set; } = 100;
}

/// <summary>
/// Configuration for the Kafka wire-protocol compatibility surface.
/// </summary>
public sealed class KafkaConfig
{
    /// <summary>
    /// Enable the Kafka wire protocol. Default: <c>true</c> (identical behaviour
    /// to today). When <c>false</c>, the broker runs NATIVE-ONLY: no Kafka
    /// listener acceptance, no <c>IKafkaRequestHandler</c> array, no Kafka
    /// <c>RequestDispatcher</c>. Kafka is native-first Surgewave's optional
    /// compatibility layer (#58 / #41).
    /// <para>
    /// Note: multi-broker clustering currently rides the Kafka wire for its
    /// inter-broker control plane (LeaderAndIsr / AlterPartition), so a
    /// native-only broker is supported for single-broker deployments; native
    /// inter-broker control is tracked separately (#60).
    /// </para>
    /// </summary>
    public bool Enabled { get; set; } = true;
}

/// <summary>
/// Configuration for embedded Schema Registry
/// </summary>
public sealed class SchemaRegistryConfig
{
    /// <summary>
    /// Enable Schema Registry support. Default: <c>true</c>.
    /// When <c>false</c>, schema support is completely disabled (no embedded, no proxy).
    /// When <c>true</c> without <see cref="ExternalUrl"/>: embedded mode.
    /// When <c>true</c> with <see cref="ExternalUrl"/>: external mode (proxy + remote inference).
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// URL of an external standalone Schema Registry (e.g. <c>http://registry:8081</c>).
    /// When set (and <see cref="Enabled"/> is <c>true</c>), the broker proxies
    /// <c>/subjects</c>, <c>/schemas</c>, <c>/config</c> to the external instance.
    /// Inference runs locally and registers schemas at the remote.
    /// </summary>
    public string? ExternalUrl { get; set; }

    /// <summary>
    /// Path to store schema data. If null, uses DataDirectory/schemas
    /// </summary>
    public string? DataPath { get; set; }

    /// <summary>
    /// Default compatibility mode for new subjects
    /// Options: None, Backward, BackwardTransitive, Forward, ForwardTransitive, Full, FullTransitive
    /// </summary>
    public string DefaultCompatibility { get; set; } = "Backward";
}

/// <summary>
/// Configuration for transaction coordinator
/// </summary>
public sealed class TransactionConfig
{
    /// <summary>
    /// Default transaction timeout in milliseconds.
    /// Transactions not completed within this time will be aborted.
    /// Default: 60,000ms (1 minute). Max: 900,000ms (15 minutes).
    /// </summary>
    public int DefaultTimeoutMs { get; set; } = 60_000;

    /// <summary>
    /// Maximum allowed transaction timeout in milliseconds.
    /// Clients cannot request a timeout larger than this.
    /// Default: 900,000ms (15 minutes).
    /// </summary>
    public int MaxTimeoutMs { get; set; } = 900_000;

    /// <summary>
    /// Minimum allowed transaction timeout in milliseconds.
    /// Default: 1,000ms (1 second).
    /// </summary>
    public int MinTimeoutMs { get; set; } = 1_000;

    /// <summary>
    /// Interval for checking transaction timeouts in milliseconds.
    /// Default: 5,000ms (5 seconds).
    /// </summary>
    public int TimeoutCheckIntervalMs { get; set; } = 5_000;

    /// <summary>
    /// Retention period for completed transaction state in hours.
    /// After this time, completed transactions are compacted.
    /// Default: 168 hours (7 days).
    /// </summary>
    public int CompletedRetentionHours { get; set; } = 168;

    /// <summary>
    /// Interval for transaction log compaction in hours.
    /// Default: 1 hour.
    /// </summary>
    public int CompactionIntervalHours { get; set; } = 1;

    /// <summary>
    /// Enable transaction state persistence to disk.
    /// Default: true.
    /// </summary>
    public bool EnablePersistence { get; set; } = true;
}

/// <summary>
/// Configuration for tiered storage (offloading segments to remote storage)
/// </summary>
public sealed class TieredStorageConfig
{
    /// <summary>
    /// Enable tiered storage
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// Storage provider: "local", "azure", "s3", "gcp"
    /// </summary>
    public string Provider { get; set; } = "local";

    /// <summary>
    /// Path for local filesystem provider
    /// </summary>
    public string LocalPath { get; set; } = "./tiered-storage";

    /// <summary>
    /// Azure Storage connection string
    /// </summary>
    public string? AzureConnectionString { get; set; }

    /// <summary>
    /// Azure Storage container name
    /// </summary>
    public string AzureContainerName { get; set; } = "surgewave-tiered";

    /// <summary>
    /// S3 bucket name
    /// </summary>
    public string? S3BucketName { get; set; }

    /// <summary>
    /// S3 region (optional)
    /// </summary>
    public string? S3Region { get; set; }

    /// <summary>
    /// GCP bucket name
    /// </summary>
    public string? GcpBucketName { get; set; }

    /// <summary>
    /// Prefix for all remote objects
    /// </summary>
    public string Prefix { get; set; } = "";

    /// <summary>
    /// Hours to keep segments locally after tiering.
    /// -1 for indefinite local retention.
    /// </summary>
    public int LocalRetentionHours { get; set; } = 24;

    /// <summary>
    /// Hours to keep segments in remote storage.
    /// -1 for indefinite retention.
    /// </summary>
    public int RemoteRetentionHours { get; set; } = -1;

    /// <summary>
    /// Minimum segment age (hours) before tiering.
    /// </summary>
    public int TieringLagHours { get; set; } = 1;

    /// <summary>
    /// Minimum segment size (bytes) to tier.
    /// </summary>
    public long MinSegmentSizeBytes { get; set; } = 1024 * 1024; // 1 MB

    /// <summary>
    /// Maximum size of local cache for downloaded remote segments (bytes).
    /// </summary>
    public long LocalCacheSizeBytes { get; set; } = 1024L * 1024 * 1024; // 1 GB

    /// <summary>
    /// Directory for caching downloaded remote segments
    /// </summary>
    public string LocalCachePath { get; set; } = "./tiered-cache";

    /// <summary>
    /// Delete local segments after successful upload to remote
    /// </summary>
    public bool DeleteAfterUpload { get; set; } = true;

    /// <summary>
    /// Background tiering interval (seconds)
    /// </summary>
    public int TieringIntervalSeconds { get; set; } = 300;
}

/// <summary>
/// Security configuration for authentication and authorization
/// </summary>
public sealed class SecurityConfig
{
    /// <summary>
    /// The web origins, as <c>https://dashboard.example.com</c>, whose pages may open a WebSocket: a stream of the
    /// gRPC API (<c>/v3/streams</c>), of a plugin or of GraphQL. A browser lets any page open a WebSocket to any address, so a page of another
    /// origin than the broker's own is refused unless it is named here. Clients that are no browsers name no origin and
    /// are not affected. Default: none.
    /// </summary>
    public string[] WebSocketOrigins { get; set; } = [];

    /// <summary>
    /// Enable SASL authentication (default: false for dev convenience)
    /// </summary>
    public bool SaslEnabled { get; set; } = false;

    /// <summary>
    /// Enabled SASL mechanisms (default: PLAIN)
    /// Options: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
    /// </summary>
    public string[] SaslMechanisms { get; set; } = ["PLAIN"];

    /// <summary>
    /// Path to credentials file for file-based authentication
    /// Format: username:passwordHash:salt per line
    /// </summary>
    public string? CredentialsFile { get; set; }

    /// <summary>
    /// File for the SCRAM users that are added or changed while the broker runs; without it they last until the restart.
    /// The broker creates it.
    /// </summary>
    public string? ScramCredentialsFile { get; set; }

    /// <summary>
    /// In-memory user credentials for simple setups
    /// Format: "username:password" pairs
    /// </summary>
    public string[] Users { get; set; } = [];

    /// <summary>
    /// Allow unauthenticated connections when SASL is enabled
    /// Useful for migration period
    /// </summary>
    public bool AllowAnonymous { get; set; } = false;

    // TLS/SSL settings

    /// <summary>
    /// Enable TLS for encrypted connections
    /// </summary>
    public bool TlsEnabled { get; set; } = false;

    /// <summary>
    /// Path to the server certificate file: PFX/PKCS12, or PEM together with <see cref="CertificateKeyPath"/>
    /// </summary>
    public string? CertificatePath { get; set; }

    /// <summary>
    /// Path to the private key of a PEM <see cref="CertificatePath"/>; unset for a PFX
    /// </summary>
    public string? CertificateKeyPath { get; set; }

    /// <summary>
    /// Password for the certificate file
    /// </summary>
    public string? CertificatePassword { get; set; }

    /// <summary>
    /// Require client certificates for mutual TLS (mTLS)
    /// </summary>
    public bool RequireClientCertificate { get; set; } = false;

    /// <summary>
    /// Path to trusted CA certificates for client validation
    /// </summary>
    public string? TrustedCaCertificatePath { get; set; }

    /// <summary>
    /// The least TLS version of a client: <c>TLS12</c>, which takes 1.3 too, or <c>TLS13</c>. Default: <c>TLS12</c>
    /// </summary>
    public string MinTlsVersion { get; set; } = "TLS12";

    // HTTP/3 (QUIC): configure via Kestrel:Endpoints in appsettings.json
    // Set Protocols to "Http1AndHttp2AndHttp3" and provide a TLS certificate

    // Authorization (ACL) settings

    /// <summary>
    /// Enable ACL-based authorization
    /// </summary>
    public bool AclEnabled { get; set; } = false;

    /// <summary>
    /// Path to ACL configuration file
    /// Format: principal|host|resourceType|patternType|resourceName|operation|permission
    /// </summary>
    public string? AclFile { get; set; }

    /// <summary>
    /// Super users who bypass ACL checks (format: "User:admin")
    /// </summary>
    public string[] SuperUsers { get; set; } = [];

    /// <summary>
    /// Allow operations if no ACL is found (default: false = deny)
    /// </summary>
    public bool AllowIfNoAclFound { get; set; } = false;

    /// <summary>
    /// OAuth2/OIDC authentication settings for JWT token validation.
    /// </summary>
    public OAuth2Config OAuth2 { get; set; } = new();

    /// <summary>
    /// SASL/OAUTHBEARER configuration (KIP-936). Bound from
    /// <c>Surgewave:Security:OAuthBearer</c>. When <c>OAuthBearer.Enabled</c>
    /// is <c>true</c> and <c>OAUTHBEARER</c> appears in <see cref="SaslMechanisms"/>,
    /// the broker stands up a JWKS-backed JWT validator and accepts bearer
    /// tokens on the Kafka wire.
    /// </summary>
    public OAuthBearerConfig OAuthBearer { get; set; } = new();

    /// <summary>
    /// JWT authentication + authorization for the broker's HTTP admin/REST
    /// surface. Bound from <c>Surgewave:Security:RestApiAuth</c>. Disabled by
    /// default so existing deployments keep working; enable it to require a
    /// valid bearer token on management endpoints instead of leaving them open.
    /// </summary>
    public RestApiAuthConfig RestApiAuth { get; set; } = new();
}

/// <summary>
/// JWT auth for the broker's HTTP REST surface. When <see cref="Enabled"/> is
/// true, the surface is default-deny: every request except the anonymous
/// allowlist (<see cref="AnonymousPathPrefixes"/>) requires a valid bearer
/// token. This covers REST (/admin, /api), gRPC-JSON transcoding (/v3), raw
/// gRPC, Schema Registry (/subjects, …) and /bowire alike. What changes
/// something additionally requires the role of its area, such as
/// <c>surgewave-topics</c>, or <see cref="RequiredRole"/>, over gRPC as over REST.
/// </summary>
public sealed class RestApiAuthConfig
{
    /// <summary>Enable JWT auth on the HTTP REST surface. Default: false.</summary>
    public bool Enabled { get; set; } = false;

    /// <summary>OIDC issuer / authority. Falls back to <see cref="OAuth2Config.Issuer"/> when unset.</summary>
    public string? Issuer { get; set; }

    /// <summary>Expected audience, required with <see cref="Enabled"/>. Falls back to <see cref="OAuth2Config.Audience"/> when unset.</summary>
    public string? Audience { get; set; }

    /// <summary>JWKS endpoint. Falls back to <see cref="OAuth2Config.JwksUri"/>, then issuer discovery.</summary>
    public string? JwksUri { get; set; }

    /// <summary>Claim carrying role/group names. Default: "roles".</summary>
    public string RolesClaim { get; set; } = "roles";

    /// <summary>The administrator's role, which may change everything. Default: "surgewave-admin".</summary>
    public string RequiredRole { get; set; } = "surgewave-admin";

    /// <summary>
    /// Path prefixes that stay anonymous (everything else requires auth). Kept
    /// minimal on purpose: liveness/readiness probes and metrics scraping only.
    /// </summary>
    public string[] AnonymousPathPrefixes { get; set; } = ["/health", "/metrics", "/sd-targets"];

    /// <summary>
    /// Allow mutating calls to <see cref="PrivilegedWritePathPrefixes"/> from
    /// non-loopback clients while <see cref="Enabled"/> is false. Default: false.
    /// </summary>
    /// <remarks>
    /// Those endpoints grant privilege rather than merely exposing state: the
    /// trust store decides which signing keys a plugin package may carry, and the
    /// repository list decides where packages come from. With auth off they are
    /// therefore restricted to loopback, which keeps a single-host deployment
    /// working. Set this to true only when the management surface is reachable
    /// solely by trusted operators — running Control on a separate host without
    /// enabling REST auth is the usual reason.
    /// </remarks>
    public bool AllowUnauthenticatedRemoteWrites { get; set; } = false;

    /// <summary>
    /// Path prefixes whose mutating requests are loopback-only while
    /// <see cref="Enabled"/> is false. Reads are unaffected.
    /// </summary>
    public string[] PrivilegedWritePathPrefixes { get; set; } =
    [
        "/api/plugins/trusted-keys",
        "/api/plugins/repositories",
        "/api/cluster-links",
    ];

    /// <summary>Require HTTPS for OIDC metadata retrieval. Default: true.</summary>
    public bool RequireHttpsMetadata { get; set; } = true;

    /// <summary>Clock skew tolerance in minutes. Default: 5.</summary>
    public int ClockSkewMinutes { get; set; } = 5;
}

/// <summary>
/// OAuth2/OIDC authentication configuration.
/// </summary>
public sealed class OAuth2Config
{
    /// <summary>
    /// Enable OAuth2/OIDC authentication.
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// OIDC issuer URL (e.g., https://auth.example.com/realms/surgewave).
    /// </summary>
    public string? Issuer { get; set; }

    /// <summary>
    /// JWKS endpoint URL. If not set, discovered from issuer.
    /// </summary>
    public string? JwksUri { get; set; }

    /// <summary>
    /// Expected audience claim (usually client ID).
    /// </summary>
    public string? Audience { get; set; }

    /// <summary>
    /// Claim containing the username. Default: "preferred_username"
    /// </summary>
    public string UsernameClaim { get; set; } = "preferred_username";

    /// <summary>
    /// Claim containing groups/roles. Default: "groups"
    /// </summary>
    public string GroupsClaim { get; set; } = "groups";

    /// <summary>
    /// Clock skew tolerance in minutes. Default: 5
    /// </summary>
    public int ClockSkewMinutes { get; set; } = 5;

    /// <summary>
    /// JWKS cache duration in hours. Default: 1
    /// </summary>
    public int JwksCacheHours { get; set; } = 1;

    /// <summary>
    /// Require HTTPS for metadata endpoint. Default: true
    /// </summary>
    public bool RequireHttpsMetadata { get; set; } = true;

    /// <summary>
    /// Allowed signing algorithms. Default: RS256, ES256
    /// </summary>
    public string[] AllowedAlgorithms { get; set; } = ["RS256", "RS384", "RS512", "ES256", "ES384", "ES512"];

    /// <summary>
    /// Clock skew tolerance as TimeSpan.
    /// </summary>
    public TimeSpan ClockSkew => TimeSpan.FromMinutes(ClockSkewMinutes);

    /// <summary>
    /// JWKS cache duration as TimeSpan.
    /// </summary>
    public TimeSpan JwksCacheDuration => TimeSpan.FromHours(JwksCacheHours);
}

/// <summary>
/// Configuration for Kafka Connect
/// </summary>
public sealed class ConnectConfig
{
    /// <summary>
    /// Enable Kafka Connect framework
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// The user the worker signs in to the brokers as. With SASL it needs one; with ACLs, that user needs the rights to
    /// the topics of Connect and of the connectors.
    /// </summary>
    public string? SaslUsername { get; set; }

    /// <summary>The password of <see cref="SaslUsername"/>.</summary>
    public string? SaslPassword { get; set; }

    /// <summary>How the worker signs in: <c>PLAIN</c>, <c>SCRAM-SHA-256</c> or <c>SCRAM-SHA-512</c>, one of those the brokers have on.</summary>
    public string SaslMechanism { get; set; } = "PLAIN";

    /// <summary>
    /// Consumer group ID for connector offset management
    /// </summary>
    public string GroupId { get; set; } = "surgewave-connect";

    /// <summary>
    /// Topic for storing connector configurations
    /// </summary>
    public string ConfigTopic { get; set; } = "surgewave-connect-configs";

    /// <summary>
    /// Topic for storing connector offsets
    /// </summary>
    public string OffsetsTopic { get; set; } = "surgewave-connect-offsets";

    /// <summary>
    /// Topic for storing connector status
    /// </summary>
    public string StatusTopic { get; set; } = "surgewave-connect-status";

    /// <summary>
    /// Replication factor of the topics the embedded worker creates for itself: its config, offsets and status topics,
    /// the pipeline store and the topics between the nodes of a pipeline. Unset, it is
    /// <see cref="BrokerConfig.DefaultReplicationFactor"/> on a broker of a cluster, where another broker takes the
    /// worker over with what they hold (#282), and 1 on a single broker.
    /// </summary>
    [Range(1, short.MaxValue)]
    public short? InternalTopicReplicationFactor { get; set; }

    /// <summary>
    /// Directory to scan for connectors. Empty means the resolved scopes —
    /// installation, machine, user — are all scanned; see
    /// <see cref="Kuestenlogik.Surgewave.Plugins.Packaging.SurgewaveConnectorDirectories"/>.
    /// </summary>
    /// <remarks>
    /// The default used to be the literal <c>plugins</c>, resolved against the
    /// working directory, which meant the broker and the CLI never named the same
    /// place (#158). Empty rather than a literal so that "not configured" is
    /// distinguishable from "configured to exactly this" — otherwise anyone who
    /// deliberately wrote <c>plugins</c> would be treated as having said nothing.
    /// </remarks>
    public string PluginsDirectory { get; set; } = "";
}

/// <summary>
/// Configuration for audit logging
/// </summary>
public sealed class AuditConfig
{
    /// <summary>
    /// Enable audit logging
    /// </summary>
    public bool Enabled { get; set; } = false;

    /// <summary>
    /// Number of partitions for the audit log topic
    /// </summary>
    public int Partitions { get; set; } = 1;

    /// <summary>
    /// Replication factor for the audit log topic
    /// </summary>
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>
    /// Retention period for audit log in milliseconds.
    /// Default: 7 days (604800000 ms)
    /// </summary>
    public long RetentionMs { get; set; } = 7 * 24 * 60 * 60 * 1000L;

    /// <summary>
    /// Event types to include in audit log.
    /// Empty list means all events are logged (subject to ExcludeEventTypes).
    /// </summary>
    public HashSet<AuditEventType> IncludeEventTypes { get; set; } = [];

    /// <summary>
    /// Event types to exclude from audit log.
    /// Takes precedence over IncludeEventTypes.
    /// </summary>
    public HashSet<AuditEventType> ExcludeEventTypes { get; set; } = [];

    /// <summary>
    /// Exclude internal topics (topics starting with __) from audit log.
    /// Default: true
    /// </summary>
    public bool ExcludeInternalTopics { get; set; } = true;

    /// <summary>
    /// Log successful authentication events.
    /// Default: false (only log failed authentications)
    /// </summary>
    public bool LogSuccessfulAuthentication { get; set; } = false;

    /// <summary>
    /// Log authorization checks (can be very verbose).
    /// Default: false
    /// </summary>
    public bool LogAuthorizationChecks { get; set; } = false;

    // (TopicSinkEnabled / TopicName below — kept in this audit block for
    // backwards-compat; the parallel telemetry topic-sink block lives in
    // ClientTelemetryConfig.)

    /// <summary>
    /// Mirror audit events to a Surgewave topic in addition to the file sink. When
    /// enabled, every event written to <c>audit.log</c> is also produced to
    /// <see cref="TopicName"/> so a downstream SIEM / compliance pipeline can
    /// consume it through the standard Kafka wire (Confluent Audit Logs parity). Default
    /// <c>false</c>: file-only sink, no topic side effect.
    /// </summary>
    public bool TopicSinkEnabled { get; set; } = false;

    /// <summary>
    /// Name of the audit topic when <see cref="TopicSinkEnabled"/> is on. The
    /// underscore prefix marks it as an internal topic so it's hidden from
    /// regular topic listings and excluded from default consumer subscriptions
    /// — operators must opt in explicitly to consume it. Default
    /// <c>_audit_events</c>.
    /// </summary>
    public string TopicName { get; set; } = "_audit_events";
}

/// <summary>
/// Configuration for data integrity validation
/// </summary>
public sealed class DataIntegrityConfig
{
    /// <summary>
    /// Enable CRC validation when reading record batches.
    /// Default: true. Validates data integrity at the cost of some CPU overhead.
    /// </summary>
    public bool ValidateCrcOnRead { get; set; } = true;

    /// <summary>
    /// How to handle corrupted batches when detected during reads.
    /// Default: SkipAndContinue - skip corrupted batches and continue reading.
    /// </summary>
    public CorruptionRecoveryMode CorruptionRecovery { get; set; } = CorruptionRecoveryMode.SkipAndContinue;

    /// <summary>
    /// Log corruption events to the application logger.
    /// Default: true.
    /// </summary>
    public bool LogCorruptionEvents { get; set; } = true;

    /// <summary>
    /// Emit metrics for corruption detection (corrupted batches, bytes).
    /// Default: true.
    /// </summary>
    public bool EmitCorruptionMetrics { get; set; } = true;
}
