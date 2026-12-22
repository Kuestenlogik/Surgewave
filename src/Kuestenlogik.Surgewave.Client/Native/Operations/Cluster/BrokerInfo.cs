namespace Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;

/// <summary>
/// Broker information.
/// </summary>
public record BrokerInfo
{
    public int BrokerId { get; init; }
    public string Host { get; init; } = string.Empty;
    public int Port { get; init; }
    public int ReplicationPort { get; init; }
    public bool IsController { get; init; }
    public bool IsAlive { get; init; }

    /// <summary>
    /// Whether the broker is fenced: registered, but not caught up with the cluster's metadata or out of contact with the
    /// controller. It leads no partition. Always false from a broker before 0.8.0.
    /// </summary>
    public bool IsFenced { get; init; }
    public string? Rack { get; init; }
}
