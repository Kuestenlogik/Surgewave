using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Testing.Network;
using Xunit;

namespace Kuestenlogik.Surgewave.Transport.Tests;

/// <summary>
/// Tests for <see cref="LossyUdpProxy"/> drop-rate accuracy and latency injection.
/// </summary>
public class LossyUdpProxyTests
{
    [Theory]
    [InlineData(0.0)]
    [InlineData(0.5)]
    [InlineData(1.0)]
    public async Task DropRate_IsStatisticallyAccurate(double dropRate)
    {
        const int totalDatagrams = 2000;
        const double tolerance = 0.06; // ±6% acceptable variance

        // Upstream: simple echo server
        using var upstream = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        upstream.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var upstreamPort = ((IPEndPoint)upstream.LocalEndPoint!).Port;

        // Proxy
        var proxyPort = TestPorts.ReserveUdp();

        await using var proxy = new LossyUdpProxy(proxyPort, upstreamPort, dropRate, latencyMs: 0);
        _ = proxy.Start();

        // Echo loop on the upstream side
        var echoTask = Task.Run(async () =>
        {
            var buf = new byte[64];
            var from = new IPEndPoint(IPAddress.Any, 0) as EndPoint;
            for (int i = 0; i < totalDatagrams * 2; i++)
            {
                try
                {
                    var result = await upstream.ReceiveFromAsync(buf, SocketFlags.None, from);
                    await upstream.SendToAsync(buf.AsMemory(0, result.ReceivedBytes),
                        SocketFlags.None, result.RemoteEndPoint);
                }
                catch { break; }
            }
        });

        // Client: send datagrams through the proxy, count how many echoes come back
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        // Bound before the first send: an unbound socket is bound to every interface by it.
        client.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var proxyEndpoint = new IPEndPoint(IPAddress.Loopback, proxyPort);
        var payload = new byte[] { 0x42 };
        int received = 0;

        // The echoes are taken while the datagrams are sent, and the sends are paced: what no socket on the way has
        // room for is dropped by the system, and counted as if the proxy had dropped it.
        var ct = TestContext.Current.CancellationToken;
        using var nothingLeft = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var echoes = Task.Run(async () =>
        {
            var recvBuf = new byte[64];
            while (true)
            {
                await client.ReceiveAsync(recvBuf, SocketFlags.None, nothingLeft.Token);
                Interlocked.Increment(ref received);
            }
        }, ct);

        for (int i = 0; i < totalDatagrams; i++)
        {
            await client.SendToAsync(payload, SocketFlags.None, proxyEndpoint, ct);
            if (i % 20 == 19)
                await Task.Delay(1, ct);
        }

        // Until every echo is back, or none has come for half a second.
        for (var before = -1; received < totalDatagrams && before != received;)
        {
            before = received;
            await Task.Delay(500, ct);
        }

        await nothingLeft.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => echoes);

        // Expected: each direction has independent dropRate.
        // P(datagram survives both hops) = (1-dropRate)^2
        var expectedSurvivalRate = Math.Pow(1 - dropRate, 2);
        var expectedReceived = totalDatagrams * expectedSurvivalRate;
        var actualRate = (double)received / totalDatagrams;
        var expectedRate = expectedSurvivalRate;

        Assert.InRange(actualRate, expectedRate - tolerance, expectedRate + tolerance);
    }

    [Fact]
    public async Task ZeroDropRate_AllDatagramsForwarded()
    {
        using var upstream = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        upstream.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var upstreamPort = ((IPEndPoint)upstream.LocalEndPoint!).Port;

        var proxyPort = TestPorts.ReserveUdp();

        await using var proxy = new LossyUdpProxy(proxyPort, upstreamPort, dropRate: 0, latencyMs: 0);
        _ = proxy.Start();

        // Send 10 datagrams, collect them all on upstream
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        // Bound before the first send: an unbound socket is bound to every interface by it.
        client.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var proxyEp = new IPEndPoint(IPAddress.Loopback, proxyPort);
        var payload = new byte[] { 0x01 };

        for (int i = 0; i < 10; i++)
        {
            await client.SendToAsync(payload, SocketFlags.None, proxyEp);
        }

        await Task.Delay(300);
        Assert.True(proxy.ClientToBrokerForwarded >= 10);
        Assert.Equal(0, proxy.ClientToBrokerDropped);
    }
}
