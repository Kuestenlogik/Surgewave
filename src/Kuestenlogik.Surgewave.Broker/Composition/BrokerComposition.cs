using Kuestenlogik.Surgewave.Clustering.Cluster;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>What a host decides about the broker <see cref="SurgewaveBrokerServices.AddSurgewaveBroker"/> composes.</summary>
public sealed record BrokerComposition
{
    /// <summary>
    /// Whether the broker is a member of a cluster, be it one of its own: with a metadata log, a replication port and
    /// a controller. The broker application always is. Without it the broker is on its own: it leads every partition,
    /// coordinates every group and opens no replication port.
    /// </summary>
    public bool Clustered { get; init; } = true;

    /// <summary>
    /// The HTTP endpoints of the host that the other brokers are told, so that they can pass requests on to this one.
    /// </summary>
    public Func<BrokerConfig, IEnumerable<ListenerSpec>>? HttpListeners { get; init; }
}
