using System.Net;
using System.Net.Sockets;

namespace Kuestenlogik.Surgewave.Testing;

/// <summary>
/// Ports for the brokers of a test, known before any of them starts and not handed out twice (#277).
/// </summary>
/// <remarks>
/// <para>
/// The brokers of a cluster name each other by address — the controller quorum, the cluster nodes — so the
/// addresses have to exist before the first broker does (#254). A test therefore picks its ports first and lets
/// the brokers bind them afterwards.
/// </para>
/// <para>
/// Tests picked them by binding port 0, reading the port the system chose, and closing the listener again. Between
/// that and the broker's bind the port is free, and the system hands it to whoever asks next: another test picking
/// its ports, or any outgoing connection, which takes its local port from the same range. With one test at a time
/// that nearly never happened; with several at once a broker found its port taken, and the test collections were
/// run one after another for it.
/// </para>
/// <para>
/// The ports here come from below the range the system hands out by itself (32768 and up on Linux, 49152 and up on
/// Windows), so no outgoing connection takes one, and each is handed out once per process. A port is bound once to
/// see that nobody else holds it — another process, a range the system has set aside. Two test processes at once
/// start at different places in the range.
/// </para>
/// </remarks>
public static class TestPorts
{
    private const int First = 20_000;
    private const int Count = 10_000;

    private static readonly object Gate = new();
    private static int _next = (int)((uint)Environment.ProcessId * 7919u % Count);

    /// <summary>One free loopback port.</summary>
    public static int Reserve() => Reserve(1)[0];

    /// <summary><paramref name="count"/> free loopback ports, for the brokers to bind.</summary>
    public static int[] Reserve(int count) => Reserve(count, IPAddress.Loopback);

    /// <summary>One free loopback port for datagrams: the same range, looked at with a UDP socket.</summary>
    public static int ReserveUdp()
    {
        lock (Gate)
        {
            return Next(static port =>
            {
                using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
                probe.ExclusiveAddressUse = true;
                probe.Bind(new IPEndPoint(IPAddress.Loopback, port));
            }, IPAddress.Loopback);
        }
    }

    /// <summary><paramref name="count"/> ports that are free on <paramref name="address"/>.</summary>
    public static int[] Reserve(int count, IPAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);

        var ports = new int[count];
        lock (Gate)
        {
            for (var i = 0; i < count; i++)
                ports[i] = Next(address);
        }

        return ports;
    }

    // Under Gate. The next port of the range that can be bound; each is looked at once per turn through the range.
    private static int Next(IPAddress address) => Next(
        port =>
        {
            using var probe = new TcpListener(address, port);
            probe.ExclusiveAddressUse = true;
            probe.Start();
            probe.Stop();
        }, address);

    private static int Next(Action<int> bind, IPAddress address)
    {
        for (var tried = 0; tried < Count; tried++)
        {
            var port = First + _next;
            _next = (_next + 1) % Count;

            try
            {
                bind(port);
                return port;
            }
            catch (SocketException)
            {
                // Held by somebody else, or set aside by the system: the next one.
            }
        }

        throw new InvalidOperationException($"No port between {First} and {First + Count - 1} can be bound on {address}.");
    }
}
