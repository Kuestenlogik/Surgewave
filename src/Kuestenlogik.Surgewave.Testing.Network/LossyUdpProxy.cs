using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Kuestenlogik.Surgewave.Testing.Network;

/// <summary>
/// A UDP forwarding proxy that injects real packet loss and latency between
/// a UDP client and an upstream server. Intended for benchmarks and tests
/// that need to measure behaviour of UDP-based transports (QUIC, DTLS,
/// custom protocols) under configurable network impairments.
/// </summary>
/// <remarks>
/// Because the proxy sits on the wire at the UDP datagram level, dropping
/// datagrams here faithfully simulates packet loss — any reliable protocol
/// layered on top (e.g. QUIC) will engage its retransmission machinery
/// exactly as it would on a real lossy path.
///
/// For each unique source endpoint the proxy allocates an ephemeral upstream
/// socket so responses can be routed back to the correct client, allowing
/// multiple clients to share a single proxy instance.
/// </remarks>
public sealed class LossyUdpProxy : IAsyncDisposable
{
    private readonly int _listenPort;
    private readonly IPEndPoint _upstream;
    private double _dropRate;
    private readonly int _latencyMs;
    private readonly Random _random = new();
    private readonly CancellationTokenSource _cts = new();
    private readonly Socket _clientFacing;
    private readonly ConcurrentDictionary<IPEndPoint, UpstreamBinding> _bindings = new();

    private long _clientToBrokerForwarded;
    private long _clientToBrokerDropped;
    private long _brokerToClientForwarded;
    private long _brokerToClientDropped;

    /// <summary>
    /// Creates a proxy from <paramref name="listenPort"/> to <paramref name="upstreamPort"/> that drops datagrams at
    /// the given rate (0 to 1) and delays the rest.
    /// </summary>
    public LossyUdpProxy(int listenPort, int upstreamPort, double dropRate, int latencyMs)
    {
        _listenPort = listenPort;
        _upstream = new IPEndPoint(IPAddress.Loopback, upstreamPort);
        _dropRate = dropRate;
        _latencyMs = latencyMs;

        _clientFacing = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        _clientFacing.Bind(new IPEndPoint(IPAddress.Loopback, _listenPort));
    }

    /// <summary>The local port that clients send to.</summary>
    public int ListenPort => _listenPort;

    /// <summary>The share of datagrams that is dropped, from 0 to 1. Set to 1, both ends are gone for each other without a word.</summary>
    public double DropRate
    {
        get => Volatile.Read(ref _dropRate);
        set => Volatile.Write(ref _dropRate, value);
    }

    /// <summary>The datagrams passed on from the client to the broker so far.</summary>
    public long ClientToBrokerForwarded => Volatile.Read(ref _clientToBrokerForwarded);

    /// <summary>The datagrams from the client that were dropped so far.</summary>
    public long ClientToBrokerDropped => Volatile.Read(ref _clientToBrokerDropped);

    /// <summary>The datagrams passed on from the broker to the client so far.</summary>
    public long BrokerToClientForwarded => Volatile.Read(ref _brokerToClientForwarded);

    /// <summary>The datagrams from the broker that were dropped so far.</summary>
    public long BrokerToClientDropped => Volatile.Read(ref _brokerToClientDropped);

    /// <summary>The datagrams dropped in both directions.</summary>
    public long TotalDropped => ClientToBrokerDropped + BrokerToClientDropped;

    /// <summary>The datagrams passed on in both directions.</summary>
    public long TotalForwarded => ClientToBrokerForwarded + BrokerToClientForwarded;

    /// <summary>Starts forwarding datagrams.</summary>
    public Task Start() => Task.Run(ReceiveFromClientLoopAsync);

    private async Task ReceiveFromClientLoopAsync()
    {
        var buffer = new byte[64 * 1024];
        var from = new IPEndPoint(IPAddress.Any, 0) as EndPoint;

        while (!_cts.IsCancellationRequested)
        {
            SocketReceiveFromResult result;
            try
            {
                result = await _clientFacing.ReceiveFromAsync(buffer, SocketFlags.None, from, _cts.Token);
            }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { continue; }

            var clientEndpoint = (IPEndPoint)result.RemoteEndPoint;
            var payload = buffer.AsSpan(0, result.ReceivedBytes).ToArray();

            var binding = _bindings.GetOrAdd(clientEndpoint, ep => CreateBinding(ep));

            if (ShouldDrop())
            {
                Interlocked.Increment(ref _clientToBrokerDropped);
                continue;
            }

            _ = ForwardClientToBrokerAsync(binding, payload);
        }
    }

    private UpstreamBinding CreateBinding(IPEndPoint clientEndpoint)
    {
        var upstreamSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        upstreamSocket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var binding = new UpstreamBinding(upstreamSocket, clientEndpoint);
        _ = Task.Run(() => ReceiveFromBrokerLoopAsync(binding));
        return binding;
    }

    private async Task ForwardClientToBrokerAsync(UpstreamBinding binding, byte[] payload)
    {
        try
        {
            if (_latencyMs > 0)
            {
                await Task.Delay(_latencyMs, _cts.Token).ConfigureAwait(false);
            }
            await binding.Upstream.SendToAsync(payload, SocketFlags.None, _upstream, _cts.Token).ConfigureAwait(false);
            Interlocked.Increment(ref _clientToBrokerForwarded);
        }
        catch (OperationCanceledException) { }
        catch (SocketException) { }
        catch (ObjectDisposedException) { }
    }

    private async Task ReceiveFromBrokerLoopAsync(UpstreamBinding binding)
    {
        var buffer = new byte[64 * 1024];
        var from = new IPEndPoint(IPAddress.Any, 0) as EndPoint;

        while (!_cts.IsCancellationRequested)
        {
            SocketReceiveFromResult result;
            try
            {
                result = await binding.Upstream.ReceiveFromAsync(buffer, SocketFlags.None, from, _cts.Token);
            }
            catch (OperationCanceledException) { return; }
            catch (SocketException) { continue; }
            catch (ObjectDisposedException) { return; }

            var payload = buffer.AsSpan(0, result.ReceivedBytes).ToArray();

            if (ShouldDrop())
            {
                Interlocked.Increment(ref _brokerToClientDropped);
                continue;
            }

            _ = ForwardBrokerToClientAsync(binding, payload);
        }
    }

    private async Task ForwardBrokerToClientAsync(UpstreamBinding binding, byte[] payload)
    {
        try
        {
            if (_latencyMs > 0)
            {
                await Task.Delay(_latencyMs, _cts.Token).ConfigureAwait(false);
            }
            await _clientFacing.SendToAsync(payload, SocketFlags.None, binding.Client, _cts.Token).ConfigureAwait(false);
            Interlocked.Increment(ref _brokerToClientForwarded);
        }
        catch (OperationCanceledException) { }
        catch (SocketException) { }
        catch (ObjectDisposedException) { }
    }

    private bool ShouldDrop()
    {
        var dropRate = DropRate;
        if (dropRate <= 0) return false;
        double r;
        lock (_random) { r = _random.NextDouble(); }
        return r < dropRate;
    }

    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        await _cts.CancelAsync();
        try { _clientFacing.Dispose(); } catch { }
        foreach (var binding in _bindings.Values)
        {
            try { binding.Upstream.Dispose(); } catch { }
        }
        _cts.Dispose();
        await Task.CompletedTask;
    }

    private sealed class UpstreamBinding
    {
        public Socket Upstream { get; }
        public IPEndPoint Client { get; }

        public UpstreamBinding(Socket upstream, IPEndPoint client)
        {
            Upstream = upstream;
            Client = client;
        }
    }
}
