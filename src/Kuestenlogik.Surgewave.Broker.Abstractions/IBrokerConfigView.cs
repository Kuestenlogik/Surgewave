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
    int BrokerId { get; }

    // Network settings
    string Host { get; }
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

    int MaxConnectionsPerIp { get; }
    int SocketSendBufferBytes { get; }
    int SocketReceiveBufferBytes { get; }
    int MaxRequestSize { get; }

    /// <summary>How large a produced message may be, where the topic has no <c>max.message.bytes</c>.</summary>
    int MessageMaxBytes { get; }

    // Log / storage settings
    string DataDirectory { get; }
    long LogSegmentBytes { get; }
    int LogRetentionHours { get; }
    long LogRetentionBytes { get; }

    /// <summary>How far in the past a produced record's timestamp may be, where the topic does not say.</summary>
    long LogMessageTimestampBeforeMaxMs { get; }

    /// <summary>How far in the future.</summary>
    long LogMessageTimestampAfterMaxMs { get; }

    // Topic defaults
    bool AutoCreateTopics { get; }
    short DefaultReplicationFactor { get; }
    int DefaultNumPartitions { get; }

    /// <summary>The most partitions one CreateTopics request may create, all its topics together.</summary>
    int MaxPartitionsPerCreateTopicsRequest { get; }
    int MinInSyncReplicas { get; }

    // Consumer group settings
    int GroupInitialRebalanceDelayMs { get; }

    // Replication settings
    int ReplicaLagTimeMaxMs { get; }
    long ReplicaLagMaxMessages { get; }
    int ReplicaFetchMaxBytes { get; }
    int ReplicaFetchWaitMaxMs { get; }

    // Cluster settings
    string? Rack { get; }
    string? ClusterId { get; }

    /// <summary>
    /// The cluster id every client-facing answer reports — ApiVersions, Metadata, DescribeCluster, the
    /// cluster.id config: the configured id, or the one the cluster generated once and shares through its metadata
    /// log (#203). The same on every broker of a cluster; <c>null</c> on a broker that has not joined one yet.
    /// </summary>
    string? ResolvedClusterId { get; }

    // Controller / leader settings
    bool AllowAutoLeaderRebalance { get; }
    bool UncleanLeaderElectionEnable { get; }
    int LeaderImbalanceCheckIntervalSeconds { get; }
    int ControlledShutdownMaxRetries { get; }

    // Flattened Security.* reads
    bool SaslEnabled { get; }
    IReadOnlyList<string> SaslMechanisms { get; }

    /// <summary>Path to the ACL persistence file, or null when ACL persistence is off (Kafka Security handler).</summary>
    string? AclFile { get; }

    // Flattened Quotas.* reads
    long ProducerQuotaBytesPerSecond { get; }
    long ConsumerQuotaBytesPerSecond { get; }

    // Flattened Ttl.* / Deduplication.* / DelayDelivery.* reads (data-plane feature gates).
    // Flat scalars only — exposing the nested config structs through the interface would box
    // on every produce-path read (#59 b4-tier2, perf risk §5).
    bool TtlEnabled { get; }
    long DefaultTtlMs { get; }
    bool DeduplicationEnabled { get; }
    bool DelayDeliveryEnabled { get; }
}
