using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Surgewave.Core.Configuration;

/// <summary>
/// The one rule for the address a listener of the broker binds (#293): the address the configuration names, and every
/// interface only where it says so. An adapter without a bind address of its own follows the client listener, so a
/// broker that is told to listen on one address does with each of its protocols.
/// </summary>
public static class ListenerAddress
{
    /// <summary>
    /// The address the client listener binds: <paramref name="bindAddress"/> where there is one, otherwise
    /// <paramref name="host"/>, where <c>localhost</c> is every interface with <paramref name="dualMode"/> and
    /// 127.0.0.1 without.
    /// </summary>
    public static IPAddress Resolve(string? bindAddress, string host, bool dualMode)
    {
        if (!string.IsNullOrEmpty(bindAddress))
            return IPAddress.Parse(bindAddress);
        if (!host.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            return IPAddress.Parse(host);
        return dualMode ? IPAddress.IPv6Any : IPAddress.Loopback;
    }

    /// <summary>The address the client listener of the broker with <paramref name="configuration"/> binds.</summary>
    public static string OfClientListener(IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var section = configuration.GetSection("Surgewave");
        return Resolve(section["BindAddress"], section["Host"] is { Length: > 0 } host ? host : "localhost", section.GetValue("EnableDualMode", defaultValue: true))
            .ToString();
    }

    /// <summary>
    /// The endpoint to bind for a configured bind address: every interface of both address families where there is
    /// none, and of IPv4 alone on a host without IPv6.
    /// </summary>
    public static IPEndPoint EndPoint(string? bindAddress, int port)
    {
        var address = string.IsNullOrEmpty(bindAddress) ? IPAddress.IPv6Any : IPAddress.Parse(bindAddress);
        return new IPEndPoint(address.Equals(IPAddress.IPv6Any) && !Socket.OSSupportsIPv6 ? IPAddress.Any : address, port);
    }

    /// <summary>A listener on <see cref="EndPoint"/>, of both address families where that is <c>::</c>; not started.</summary>
    public static TcpListener Listener(string? bindAddress, int port)
    {
        var endPoint = EndPoint(bindAddress, port);
        var listener = new TcpListener(endPoint);
        if (endPoint.Address.Equals(IPAddress.IPv6Any))
            listener.Server.DualMode = true;
        return listener;
    }
}
