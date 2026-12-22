namespace Kuestenlogik.Surgewave.Broker.Hosting;

/// <summary>
/// What is different for the embedded Connect worker of a broker that is one of several (#282): one broker of the
/// cluster runs it, the leader of the config topic's partition, and what it stores is to outlive that broker.
/// </summary>
public static class EmbeddedConnectInCluster
{
    /// <summary>
    /// True when <paramref name="config"/> enables the embedded Connect worker and names more than one broker, as a
    /// cluster node or as a controller voter.
    /// </summary>
    public static bool Applies(BrokerConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);

        return config.Connect.Enabled
            && (Count(config.ClusterNodes) > 1 || Count(config.ControllerQuorumVoters) > 1);
    }

    /// <summary>
    /// The replicas of the topics the embedded worker creates: as configured, else as many as any topic of a cluster
    /// has, and one on a single broker.
    /// </summary>
    public static short StoreReplicationFactor(BrokerConfig config) =>
        config.Connect.InternalTopicReplicationFactor ?? (Applies(config) ? config.DefaultReplicationFactor : (short)1);

    private static int Count(string? list) =>
        string.IsNullOrWhiteSpace(list)
            ? 0
            : list.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Length;
}
