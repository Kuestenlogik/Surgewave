using System.Net;
using System.Net.Sockets;

namespace Kuestenlogik.Surgewave.Transport.Tcp;

/// <summary>
/// Peer transport backed by raw TCP sockets. Each <see cref="IPeerConnection"/>
/// wraps a <see cref="TcpClient"/> and exposes its <see cref="NetworkStream"/>.
/// </summary>
public sealed class TcpPeerTransport : IPeerTransport
{
    /// <summary>The name the transport is registered and configured under.</summary>
    public const string TransportName = "tcp";

    /// <inheritdoc/>
    public string Name => TransportName;

    /// <inheritdoc/>
    public async ValueTask<IPeerConnection> ConnectAsync(
        string host,
        int port,
        CancellationToken cancellationToken = default)
    {
        TcpClient? client = null;
        try
        {
            client = new TcpClient { NoDelay = true };
            await client.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);
            var connection = new TcpPeerConnection(client);
            client = null; // ownership transferred
            PeerTransportMetrics.Instance.RecordConnectionOpened(TransportName);
            PeerTransportMetrics.Instance.IncrementActiveConnections(TransportName);
            return connection;
        }
        finally
        {
            client?.Dispose();
        }
    }

    /// <inheritdoc/>
    public IPeerListener CreateListener(IPEndPoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return new TcpPeerListener(endpoint);
    }
}

internal sealed class TcpPeerConnection : IPeerConnection
{
    private readonly TcpClient _client;
    private readonly NetworkStream _stream;
    // Single-stream serialisation for AcquireStreamAsync callers. TCP can only
    // safely carry one concurrent RPC on a given connection, so the lease
    // blocks on this semaphore and releases it on dispose.
    // Not disposed with the connection (#283): a caller that waited for its turn would wait for good, and the holder's
    // release would throw in place of the error it has to report. Without a wait handle there is nothing to free.
#pragma warning disable CA2213
    private readonly SemaphoreSlim _streamLock = new(1, 1);
#pragma warning restore CA2213
    private int _disposed;

    public TcpPeerConnection(TcpClient client)
    {
        _client = client;
        _stream = client.GetStream();
    }

    public Stream Stream => _stream;
    public EndPoint? RemoteEndPoint => _client.Client?.RemoteEndPoint;
    public bool IsConnected => _client.Connected;

    public async ValueTask<IPeerStreamLease> AcquireStreamAsync(CancellationToken cancellationToken = default)
    {
        return await LeaseStreamAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IPeerStreamLease> AcceptInboundStreamAsync(CancellationToken cancellationToken = default)
    {
        // TCP: only one stream per connection. Serialise access via the same
        // lock so server-side reads don't overlap with client-side writes.
        return await LeaseStreamAsync(cancellationToken).ConfigureAwait(false);
    }

    // One caller after the other; each that still waits when the connection is disposed is told so in its turn.
    private async ValueTask<IPeerStreamLease> LeaseStreamAsync(CancellationToken cancellationToken)
    {
        await _streamLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        if (Volatile.Read(ref _disposed) != 0)
        {
            _streamLock.Release();
            throw new ObjectDisposedException(nameof(TcpPeerConnection));
        }

        return new TcpPeerStreamLease(_stream, () => _streamLock.Release());
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        await _stream.DisposeAsync().ConfigureAwait(false);
        _client.Dispose();
        PeerTransportMetrics.Instance.RecordConnectionClosed(TcpPeerTransport.TransportName);
        PeerTransportMetrics.Instance.DecrementActiveConnections(TcpPeerTransport.TransportName);
    }

    private sealed class TcpPeerStreamLease : IPeerStreamLease
    {
        private readonly Action _release;
        private int _disposed;

        public TcpPeerStreamLease(Stream stream, Action release)
        {
            Stream = stream;
            _release = release;
        }

        public Stream Stream { get; }

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _release();
            }
            return ValueTask.CompletedTask;
        }
    }
}

internal sealed class TcpPeerListener : IPeerListener
{
    private readonly TcpListener _listener;
    private bool _started;

    public TcpPeerListener(IPEndPoint endpoint)
    {
        _listener = new TcpListener(endpoint);
    }

    public IPEndPoint LocalEndPoint => (IPEndPoint)_listener.LocalEndpoint;

    /// <summary>
    /// Binds and starts listening, retrying briefly when the endpoint asked the
    /// operating system to choose the port.
    /// </summary>
    /// <remarks>
    /// On a wildcard port, <c>EADDRINUSE</c> cannot mean "someone holds this port" —
    /// no port was named. It means the system could not hand out an ephemeral one,
    /// which on a loaded machine with many sockets in TIME_WAIT is transient and
    /// clears in milliseconds. Failing there took down whichever component was
    /// starting: #151 was a replication listener losing that race, faulting the
    /// cluster task, and surfacing minutes later out of DisposeAsync.
    ///
    /// An explicit port is the opposite case and is deliberately not retried: there
    /// the error means exactly what it says, and retrying would trade a clear
    /// failure for a slow one.
    /// </remarks>
    public async ValueTask StartAsync(CancellationToken cancellationToken = default)
    {
        if (_started) return;

        var wildcardPort = ((IPEndPoint)_listener.LocalEndpoint).Port == 0;
        const int attempts = 5;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                _listener.Start();
                _started = true;
                return;
            }
            catch (SocketException ex) when (
                ex.SocketErrorCode == SocketError.AddressAlreadyInUse
                && wildcardPort
                && attempt < attempts)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50 * attempt), cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    public async ValueTask<IPeerConnection> AcceptAsync(CancellationToken cancellationToken = default)
    {
        TcpClient? client = null;
        try
        {
            client = await _listener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
            client.NoDelay = true;
            var connection = new TcpPeerConnection(client);
            client = null;
            return connection;
        }
        finally
        {
            client?.Dispose();
        }
    }

    public ValueTask DisposeAsync()
    {
        _listener.Stop();
        _listener.Dispose();
        return ValueTask.CompletedTask;
    }
}
