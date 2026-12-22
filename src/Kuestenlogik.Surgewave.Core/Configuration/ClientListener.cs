using System.Globalization;

namespace Kuestenlogik.Surgewave.Core.Configuration;

/// <summary>
/// A further listener for clients next to the broker's own (#273): a port, and the address the clients that come in
/// on it are told for every broker. Clients inside a container network or a Kubernetes cluster and clients outside of
/// it reach the same broker under different names, and each is answered with the names of its own side. Kafka's
/// <c>listeners</c> and <c>advertised.listeners</c> with a listener per name.
/// </summary>
/// <remarks>
/// The listener is known in the cluster by its <see cref="Name"/>, which has to be the same on every broker. The
/// advertised address may depend on the broker id, so that brokers that share one configuration, as the pods of a
/// StatefulSet do, still advertise one address each.
/// </remarks>
public sealed class ClientListener
{
    /// <summary>What stands for the broker id in <see cref="AdvertisedHost"/>.</summary>
    public const string BrokerIdPlaceholder = "{id}";

    /// <summary>The name of the listener, the same on every broker of the cluster, <c>EXTERNAL</c> for example.</summary>
    public string Name { get; set; } = "";

    /// <summary>The port the listener binds.</summary>
    public int Port { get; set; }

    /// <summary>The IP address the listener binds. Unset, it binds what the broker's own client listener binds.</summary>
    public string? BindAddress { get; set; }

    /// <summary>
    /// The host name or IP address clients of this listener are told; <c>{id}</c> in it is the broker id, as in
    /// <c>broker-{id}.example.com</c>.
    /// </summary>
    public string AdvertisedHost { get; set; } = "";

    /// <summary>
    /// The advertised host by broker id, for addresses that follow no pattern, as those of load balancers. A broker
    /// that is not named here advertises <see cref="AdvertisedHost"/>.
    /// </summary>
    public Dictionary<string, string> AdvertisedHosts { get; set; } = [];

    /// <summary>The port clients of this listener are told. Unset, it is <see cref="Port"/>.</summary>
    public int? AdvertisedPort { get; set; }

    /// <summary>
    /// Whether the broker id is added to the advertised port: broker 2 with an advertised port of 31000 is then
    /// reached on 31002. For one address with a port per broker, as the node ports of a Kubernetes cluster are.
    /// </summary>
    public bool AdvertisedPortPlusBrokerId { get; set; }

    /// <summary>The host clients of this listener are told for the broker with this id.</summary>
    public string HostOf(int brokerId)
    {
        var id = brokerId.ToString(CultureInfo.InvariantCulture);
        return AdvertisedHosts.TryGetValue(id, out var host) && host.Length > 0
            ? host
            : AdvertisedHost.Replace(BrokerIdPlaceholder, id, StringComparison.Ordinal);
    }

    /// <summary>The port clients of this listener are told for the broker with this id.</summary>
    public int PortOf(int brokerId) => (AdvertisedPort ?? Port) + (AdvertisedPortPlusBrokerId ? brokerId : 0);
}
