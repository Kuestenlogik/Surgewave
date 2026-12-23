namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Protocol-neutral read-only view over the static broker configuration that the
/// Kafka config handler surfaces via DescribeConfigs. Implemented by the broker's
/// <c>BrokerConfig</c>: the directly-read scalars are satisfied implicitly by its
/// public getters, while the nested <c>Security.*</c> / <c>Quotas.*</c> reads are
/// flattened here and provided as explicit interface implementations so they stay
/// off <c>BrokerConfig</c>'s public surface (#59 b4-tier2).
/// </summary>
public interface IBrokerConfigView
{
    // Core broker identity
    /// <summary>The id of the broker in the cluster.</summary>
    int BrokerId { get; }

    // Network settings
    /// <summary>The address the broker listens on.</summary>
    string Host { get; }

    /// <summary>The port the broker listens on.</summary>
    int Port { get; }

    /// <summary>
    /// The address a client that came in on the further listener with this name is told for this broker (#273);
    /// <c>null</c> is the broker's own listener, <see cref="Host"/> and <see cref="Port"/>.
    /// </summary>
    (string Host, int Port) EndpointFor(string? listener);

    /// <summary>Kafka's <c>listeners</c>: what the client listeners bind.</summary>
    string DescribeListeners();

    /// <summary>Kafka's <c>advertised.listeners</c>: what the clients of each listener are told.</summary>
    string DescribeAdvertisedListeners();

    /// <summary>The most connections one address may hold.</summary>
    int MaxConnectionsPerIp { get; }

    /// <summary>The size of the send buffer of a connection, in bytes.</summary>
    int SocketSendBufferBytes { get; }

    /// <summary>The size of the receive buffer of a connection, in bytes.</summary>
    int SocketReceiveBufferBytes { get; }

    /// <summary>The largest request that is accepted, in bytes.</summary>
    int MaxRequestSize { get; }

    /// <summary>How large a produced message may be, where the topic has no <c>max.message.bytes</c>.</summary>
    int MessageMaxBytes { get; }

    // Log / storage settings
    /// <summary>The directory the logs are kept in.</summary>
    string DataDirectory { get; }

    /// <summary>The size at which a log segment is closed and a new one begun, in bytes.</summary>
    long LogSegmentBytes { get; }

    /// <summary>For how many hours records are kept.</summary>
    int LogRetentionHours { get; }

    /// <summary>How many bytes a partition keeps. A negative value means no limit.</summary>
    long LogRetentionBytes { get; }

    /// <summary>How far in the past a produced record's timestamp may be, where the topic does not say.</summary>
    long LogMessageTimestampBeforeMaxMs { get; }

    /// <summary>How far in the future.</summary>
    long LogMessageTimestampAfterMaxMs { get; }

    // Topic defaults
    /// <summary>Whether a topic that does not exist is created on first use.</summary>
    bool AutoCreateTopics { get; }

    /// <summary>The replication factor of a topic that is created without one.</summary>
    short DefaultReplicationFactor { get; }

    /// <summary>The partition count of a topic that is created without one.</summary>
    int DefaultNumPartitions { get; }

    /// <summary>The most partitions one CreateTopics request may create, all its topics together.</summary>
    int MaxPartitionsPerCreateTopicsRequest { get; }

    /// <summary>How many replicas have to be in sync for a write with <c>acks=all</c>.</summary>
    int MinInSyncReplicas { get; }

    // Consumer group settings
    /// <summary>How long the first rebalance of an empty group waits for more members, in milliseconds.</summary>
    int GroupInitialRebalanceDelayMs { get; }

    // Replication settings
    /// <summary>How long a follower may lag before it leaves the in-sync replicas, in milliseconds.</summary>
    int ReplicaLagTimeMaxMs { get; }

    /// <summary>How many messages a follower may lag before it leaves the in-sync replicas.</summary>
    long ReplicaLagMaxMessages { get; }

    /// <summary>The most bytes a follower fetches at once.</summary>
    int ReplicaFetchMaxBytes { get; }

    /// <summary>How long the leader holds back a follower's fetch when there is nothing new, in milliseconds.</summary>
    int ReplicaFetchWaitMaxMs { get; }

    // Cluster settings
    /// <summary>The rack the broker stands in, or <c>null</c>.</summary>
    string? Rack { get; }

    /// <summary>The id of the cluster, or <c>null</c> if none is configured.</summary>
    string? ClusterId { get; }

    /// <summary>
    /// The cluster id every client-facing answer reports — ApiVersions, Metadata, DescribeCluster, the
    /// cluster.id config: the configured id, or the one the cluster generated once and shares through its metadata
    /// log (#203). The same on every broker of a cluster; <c>null</c> on a broker that has not joined one yet.
    /// </summary>
    string? ResolvedClusterId { get; }

    // Controller / leader settings
    /// <summary>Whether leadership is moved back to the preferred replicas on its own.</summary>
    bool AllowAutoLeaderRebalance { get; }

    /// <summary>Whether a replica that is not in sync may become the leader when no other is left.</summary>
    bool UncleanLeaderElectionEnable { get; }

    /// <summary>How often the leader imbalance is checked, in seconds.</summary>
    int LeaderImbalanceCheckIntervalSeconds { get; }

    /// <summary>How often a controlled shutdown is tried again.</summary>
    int ControlledShutdownMaxRetries { get; }

    // Flattened Security.* reads
    /// <summary>Whether clients have to authenticate over SASL.</summary>
    bool SaslEnabled { get; }

    /// <summary>Whether a client may also stay unauthenticated where SASL is on.</summary>
    bool AllowAnonymous { get; }

    /// <summary>The SASL mechanisms that are offered.</summary>
    IReadOnlyList<string> SaslMechanisms { get; }

    /// <summary>Path to the ACL persistence file, or null when ACL persistence is off (Kafka Security handler).</summary>
    string? AclFile { get; }

    // Flattened Quotas.* reads
    /// <summary>How many bytes a producer may send per second.</summary>
    long ProducerQuotaBytesPerSecond { get; }

    /// <summary>How many bytes a consumer may fetch per second.</summary>
    long ConsumerQuotaBytesPerSecond { get; }

    // Flattened Ttl.* / Deduplication.* / DelayDelivery.* reads (data-plane feature gates).
    // Flat scalars only — exposing the nested config structs through the interface would box
    // on every produce-path read (#59 b4-tier2, perf risk §5).
    /// <summary>Whether records can carry a time to live.</summary>
    bool TtlEnabled { get; }

    /// <summary>The time to live of records that carry none, in milliseconds.</summary>
    long DefaultTtlMs { get; }

    /// <summary>Whether repeated records are recognized and dropped.</summary>
    bool DeduplicationEnabled { get; }

    /// <summary>Whether records can be held back until a later time.</summary>
    bool DelayDeliveryEnabled { get; }
}
