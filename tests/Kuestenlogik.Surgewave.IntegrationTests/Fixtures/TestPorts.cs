using System.Net;
using System.Net.Sockets;

namespace Kuestenlogik.Surgewave.IntegrationTests.Fixtures;

/// <summary>
/// Ports for the brokers of a test cluster, known before any of them starts.
/// </summary>
/// <remarks>
/// The brokers of a cluster name each other by address — the controller quorum, the cluster nodes — so the
/// addresses have to exist before the first broker does. A fixture that let each broker pick its ports as it
/// started could only tell the later brokers about the earlier ones, and told the earlier ones about the later
/// ones by writing into their cluster state (#254).
/// </remarks>
internal static class TestPorts
{
    /// <summary>
    /// <paramref name="count"/> free loopback ports, all held at once so that none is handed out twice, and
    /// released on return for the brokers to bind.
    /// </summary>
    public static int[] Reserve(int count)
    {
        var listeners = new List<TcpListener>(count);
        try
        {
            for (var i = 0; i < count; i++)
            {
                var listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                listeners.Add(listener);
            }

            return [.. listeners.Select(l => ((IPEndPoint)l.LocalEndpoint).Port)];
        }
        finally
        {
            foreach (var listener in listeners)
                listener.Stop();
        }
    }
}
