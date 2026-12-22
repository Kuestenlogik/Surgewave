using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// The brokers a response sends a client to (KIP-951, #247): each leader named with a NOT_LEADER_OR_FOLLOWER, once, with
/// where to reach it from the listener the client came in on (#273). The client goes there at once instead of asking for the metadata first.
/// </summary>
internal struct LeaderEndpoints(IPartitionLeadership? leadership, string? listener)
{
    private Dictionary<int, BrokerEndpoint>? _brokers;

    /// <summary>
    /// Adds the broker; false when this broker does not know where to reach it, and the client is better off asking for
    /// the metadata.
    /// </summary>
    public bool Add(int brokerId)
    {
        if (_brokers?.ContainsKey(brokerId) == true)
            return true;
        if (leadership?.EndpointOf(brokerId, listener) is not { } endpoint)
            return false;

        (_brokers ??= []).Add(brokerId, endpoint);
        return true;
    }

    /// <summary>The brokers added, in the form of the response.</summary>
    public readonly List<T> As<T>(Func<int, BrokerEndpoint, T> form)
        => _brokers is null ? [] : [.. _brokers.Select(broker => form(broker.Key, broker.Value))];
}
