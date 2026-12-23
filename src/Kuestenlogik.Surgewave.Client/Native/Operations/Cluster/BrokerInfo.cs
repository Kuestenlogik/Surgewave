namespace Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;

/// <summary>
/// Broker information.
/// </summary>
public record BrokerInfo
{
    /// <summary>The id of the broker.</summary>
    public int BrokerId { get; init; }

    /// <summary>The host clients reach the broker at.</summary>
    public string Host { get; init; } = string.Empty;

    /// <summary>The port clients reach the broker at.</summary>
    public int Port { get; init; }

    /// <summary>The port other brokers replicate from.</summary>
    public int ReplicationPort { get; init; }

    /// <summary>Whether the broker is the controller of the cluster.</summary>
    public bool IsController { get; init; }

    /// <summary>Whether the broker is alive.</summary>
    public bool IsAlive { get; init; }

    /// <summary>
    /// Whether the broker is fenced: registered, but not caught up with the cluster's metadata or out of contact with the
    /// controller. It leads no partition. Always false from a broker before 0.8.0.
    /// </summary>
    public bool IsFenced { get; init; }

    /// <summary>The rack the broker stands in, or <c>null</c>.</summary>
    public string? Rack { get; init; }
}
