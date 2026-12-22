namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>
/// Cluster configuration options.
/// </summary>
public sealed class ClusterOptions
{
    /// <summary>
    /// Whether the broker is one of a cluster: <see cref="Nodes"/>, <see cref="ControllerQuorumVoters"/> and
    /// <see cref="ReplicationPort"/> are used only then.
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Cluster ID. Unset, the broker generates one once and persists it in its data directory (#203).
    /// </summary>
    public string? ClusterId { get; set; }

    /// <summary>
    /// The other brokers of the cluster, each as "brokerId:host:port:replicationPort".
    /// </summary>
    public List<string> Nodes { get; set; } = [];

    /// <summary>
    /// The brokers that vote on metadata, each as "brokerId@host:replicationPort", the same on every broker. Required
    /// as soon as <see cref="Nodes"/> names another broker.
    /// </summary>
    public List<string> ControllerQuorumVoters { get; set; } = [];

    /// <summary>
    /// Replication port for inter-broker communication.
    /// Default: 9094.
    /// </summary>
    public int ReplicationPort { get; set; } = 9094;

    /// <summary>
    /// Rack ID for rack-aware replica placement.
    /// </summary>
    public string? Rack { get; set; }
}
