using System.Diagnostics;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Streaming;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>
/// Manages connection lifecycle for Surgewave native client.
/// Handles transport creation, connection, and disposal.
/// </summary>
public sealed class SurgewaveConnectionManager : IAsyncDisposable
{
    // Ensure TCP transport is registered
    static SurgewaveConnectionManager()
    {
        TcpTransportRegistration.Register();
    }

    // How long one broker of several is waited for before the next is tried. A single one has all the time there is.
    private static readonly TimeSpan BrokerConnectTimeout = TimeSpan.FromSeconds(10);

    // Empty where the transport was handed in: there is no broker then to make another one for.
    private readonly BrokerAddress[] _brokers;
    private readonly bool _enablePipelining;
    private readonly SurgewaveTransportType _transportType;
    private readonly ILogger _logger;
#pragma warning disable CA2213 // Holds nothing to release: its wait handle is never asked for. See DisposeAsync.
    private readonly SemaphoreSlim _connecting = new(1, 1);
#pragma warning restore CA2213
    private volatile ISurgewaveTransport? _transport;
    private volatile bool _established;
    private readonly Streaming.StreamSubscriptions _subscriptions = new();
    private readonly CancellationTokenSource _disposing = new();
    private bool _disposed;
    private int _nextBroker;
    private bool _enableCompression = true;

    /// <summary>
    /// Creates a connection manager with host and port.
    /// </summary>
    public SurgewaveConnectionManager(string host, int port, bool enablePipelining = true)
        : this(host, port, SurgewaveTransportType.Tcp, enablePipelining)
    {
    }

    /// <summary>
    /// Creates a connection manager with specific transport type.
    /// </summary>
    public SurgewaveConnectionManager(
        string host,
        int port,
        SurgewaveTransportType transportType,
        bool enablePipelining = true,
        ILogger? logger = null)
        : this([new BrokerAddress(host, port)], transportType, enablePipelining, logger)
    {
    }

    /// <summary>
    /// Creates a connection manager for whichever of the brokers can be connected to, tried in this order.
    /// </summary>
    public SurgewaveConnectionManager(
        IReadOnlyList<BrokerAddress> brokers,
        SurgewaveTransportType transportType = SurgewaveTransportType.Tcp,
        bool enablePipelining = true,
        ILogger? logger = null)
    {
        ArgumentOutOfRangeException.ThrowIfZero(brokers.Count, nameof(brokers));
        _brokers = [.. brokers];
        _enablePipelining = enablePipelining;
        _transportType = transportType;
        _logger = logger ?? NullLogger.Instance;
    }

    /// <summary>
    /// Creates a connection manager with a pre-existing transport.
    /// </summary>
    public SurgewaveConnectionManager(ISurgewaveTransport transport)
    {
        _transport = transport;
        _brokers = [];
        _transportType = transport.TransportType;
        _logger = NullLogger.Instance;
    }

    /// <summary>
    /// Whether the transport is currently connected.
    /// </summary>
    public bool IsConnected => _transport?.IsConnected ?? false;

    /// <summary>
    /// Enable or disable compression for large payloads (default: enabled).
    /// </summary>
    public bool CompressionEnabled
    {
        get => _enableCompression;
        set => _enableCompression = value;
    }

    /// <summary>
    /// How long to try for a connection before giving up with a <see cref="BrokerUnreachableException"/>, over all
    /// attempts and brokers. One minute unless set; <see cref="Timeout.InfiniteTimeSpan"/> leaves the number of
    /// attempts as the only limit.
    /// </summary>
    public TimeSpan ConnectTimeout { get; set; } = DefaultConnectTimeout;

    internal static readonly TimeSpan DefaultConnectTimeout = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How long the broker may stay silent while something waits for it, before the connection counts as lost: a
    /// request for its answer, or a subscription for its next record. Two minutes unless set;
    /// <see cref="Timeout.InfiniteTimeSpan"/> waits without an end. Applies to connections made after it is set.
    /// </summary>
    /// <inheritdoc cref="TransportOptions.ResponseTimeout" path="/summary/para"/>
    public TimeSpan ResponseTimeout { get; set; } = TransportOptions.DefaultResponseTimeout;

    /// <summary>
    /// How long to go on where something answers, but not in the native protocol: set while a client finds out which
    /// protocol the broker speaks. Where nothing listens, <see cref="ConnectTimeout"/> applies alone.
    /// </summary>
    internal TimeSpan? DetectionTimeout { get; set; }

    /// <summary>
    /// Whether a request made after the connection was lost connects again first, to the next broker of the list. The
    /// request that was waiting when it went fails either way: whether the broker carried it out is not known. Off
    /// unless set.
    /// </summary>
    public bool AutoReconnect { get; set; }

    /// <summary>
    /// The user to sign in as on every connection, where the broker takes requests of its users only; null to connect
    /// without. Applies to connections made after it is set.
    /// </summary>
    public SaslOptions? Sasl { get; set; }

    /// <summary>
    /// Maximum number of connection attempts before giving up. One attempt tries every broker once.
    /// </summary>
    public int MaxConnectRetries { get; set; } = 10;

    /// <summary>
    /// Base delay between connection retries (doubles each attempt, capped at 10s).
    /// </summary>
    public TimeSpan ConnectRetryBaseDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Connects to the first broker that can be connected to. Tries again until <see cref="ConnectTimeout"/> or
    /// <see cref="MaxConnectRetries"/> is reached. A client that has a connection keeps it; one that has lost it
    /// starts with the broker behind the one it was connected to.
    /// </summary>
    /// <exception cref="BrokerUnreachableException">The limit was reached without a connection.</exception>
    public Task ConnectAsync(CancellationToken cancellationToken = default)
        => ConnectAsync(replace: false, cancellationToken);

    /// <summary>
    /// Connects to the next broker whether or not the connection there is looks alive, for a caller to whom it has
    /// just failed.
    /// </summary>
    internal Task ReconnectAsync(CancellationToken cancellationToken)
        => ConnectAsync(replace: true, cancellationToken);

    private async Task ConnectAsync(bool replace, CancellationToken cancellationToken)
    {
        await _connecting.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (!replace && _established && IsUsable)
                return;

            using var ended = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposing.Token);
            await EstablishAsync(ended.Token).ConfigureAwait(false);
            _established = true;
        }
        catch (OperationCanceledException) when (_disposed && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(GetType().FullName);
        }
        finally
        {
            _connecting.Release();
        }
    }

    private async Task EstablishAsync(CancellationToken cancellationToken)
    {
        if (_brokers.Length == 0)
        {
            // A transport that was handed in is the only one there is.
            await _transport!.ConnectAsync(cancellationToken).ConfigureAwait(false);
            await SignInAsync(_transport, cancellationToken).ConfigureAwait(false);
            return;
        }

        var started = Stopwatch.GetTimestamp();
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (ConnectTimeout != Timeout.InfiniteTimeSpan)
            limit.CancelAfter(ConnectTimeout);

        Exception? lastFailure = null;
        var answered = false;
        for (var attempt = 1; ; attempt++)
        {
            for (var tried = 0; tried < _brokers.Length; tried++)
            {
                var broker = _brokers[_nextBroker];
                _nextBroker = (_nextBroker + 1) % _brokers.Length;

                try
                {
                    await ConnectToAsync(broker, limit.Token).ConfigureAwait(false);
                    return;
                }
                catch (Exception ex) when (ex is not (BrokerAuthenticationException or NotSupportedException))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    answered |= ex is not System.Net.Sockets.SocketException && !limit.IsCancellationRequested;

                    // The limit cutting an attempt short says less than what went wrong before it.
                    if (lastFailure is null || !limit.IsCancellationRequested)
                        lastFailure = ex;
                    if (limit.IsCancellationRequested)
                        throw GaveUp();

                    _logger.LogDebug(ex, "Surgewave broker {Broker} not reachable", broker);
                }
            }

            var delay = TimeSpan.FromTicks(
                Math.Min(ConnectRetryBaseDelay.Ticks * (1L << Math.Min(attempt - 1, 4)),
                         TimeSpan.FromSeconds(10).Ticks));

            // A wait that ends after the limit is not worth starting.
            var resumesAt = Stopwatch.GetElapsedTime(started) + delay;
            if (attempt >= MaxConnectRetries
                || (ConnectTimeout != Timeout.InfiniteTimeSpan && resumesAt >= ConnectTimeout)
                || (answered && resumesAt >= DetectionTimeout))
            {
                throw GaveUp();
            }

            _logger.LogWarning(lastFailure,
                "Surgewave broker not reachable ({Brokers}), attempt {Attempt}/{MaxRetries}. Retry in {Delay}s",
                string.Join(", ", _brokers), attempt, MaxConnectRetries, delay.TotalSeconds);

            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);

            BrokerUnreachableException GaveUp()
                => new(_brokers, attempt, Stopwatch.GetElapsedTime(started), lastFailure) { SomethingAnswered = answered };
        }
    }

    private async Task ConnectToAsync(BrokerAddress broker, CancellationToken cancellationToken)
    {
        // A fresh transport for every attempt: one that failed, or whose connection ended, does not connect again.
        if (_transport is { } previous)
            await previous.DisposeAsync().ConfigureAwait(false);

        _transport = await SurgewaveTransportFactory.CreateAsync(
            new TransportOptions
            {
                Host = broker.Host,
                Port = broker.Port,
                EnablePipelining = _enablePipelining,
                ResponseTimeout = ResponseTimeout,
            },
            _transportType).ConfigureAwait(false);

        if ((DetectionTimeout ?? (_brokers.Length > 1 ? BrokerConnectTimeout : null)) is not { } patience)
        {
            await _transport.ConnectAsync(cancellationToken).ConfigureAwait(false);
            await SignInAsync(_transport, cancellationToken).ConfigureAwait(false);
            return;
        }

        using var turn = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        turn.CancelAfter(patience);
        try
        {
            await _transport.ConnectAsync(turn.Token).ConfigureAwait(false);
            await SignInAsync(_transport, turn.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"{broker} did not answer within {patience.TotalSeconds} s");
        }
    }

    private Task SignInAsync(ISurgewaveTransport transport, CancellationToken cancellationToken)
        => Sasl is { } user ? NativeSignIn.SignInAsync(transport, user, cancellationToken) : Task.CompletedTask;

    /// <summary>Whether there is another broker to connect to: not over a transport that was handed in.</summary>
    internal bool CanConnectElsewhere => _brokers.Length > 0;

    /// <summary>Whether a request can be sent now, without connecting first.</summary>
    internal bool HasAConnection => _established && IsUsable;

    /// <summary>A connection to another broker of the cluster, made as this one is. The caller connects and disposes it.</summary>
    internal SurgewaveConnectionManager ForBroker(BrokerAddress broker, TimeSpan connectTimeout) => new(
        [broker], _transportType, _enablePipelining, _logger)
    {
        ConnectTimeout = connectTimeout,
        MaxConnectRetries = 1,
        ResponseTimeout = ResponseTimeout,
        CompressionEnabled = CompressionEnabled,
        Sasl = Sasl,
    };

    private bool IsUsable => _transport is { IsConnected: true, ConnectionEnded.IsCompleted: false };

    // Also while another request is reconnecting: this one then waits for the same connection.
    private bool HasToReconnect => AutoReconnect && _established && !IsUsable;

    private async ValueTask<ISurgewaveTransport> ConnectedTransportAsync(CancellationToken cancellationToken)
    {
        if (HasToReconnect)
            await ConnectAsync(cancellationToken).ConfigureAwait(false);

        var transport = _transport;
        EnsureConnected(transport);
        return transport!;
    }

    /// <summary>
    /// Send a request and receive a response.
    /// </summary>
    internal async Task<(SurgewaveResponseHeader Header, ReadOnlyMemory<byte> Payload)> SendRequestAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        var transport = await ConnectedTransportAsync(cancellationToken).ConfigureAwait(false);
        var result = await transport.SendRequestAsync(opCode, payload, _enableCompression, cancellationToken);
        return (result.Header, result.Payload);
    }

    /// <summary>
    /// Send a request and receive a response whose payload may be borrowed from the transport's
    /// pool (#80). The caller must dispose the lease once it has decoded or copied the payload —
    /// see <see cref="SurgewaveResponseLease"/> for the contract.
    /// </summary>
    internal async Task<SurgewaveResponseLease> SendRequestLeasedAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        var transport = await ConnectedTransportAsync(cancellationToken).ConfigureAwait(false);
        return await transport.SendRequestLeasedAsync(opCode, payload, _enableCompression, cancellationToken);
    }

    /// <inheritdoc cref="Streaming.StreamSubscriptions.Add"/>
    internal void AddSubscription(string subscriptionId, Action<StreamRecordPayload, int> onBatch)
    {
        var transport = _transport;
        EnsureConnected(transport);
        _subscriptions.Add(transport!, subscriptionId, onBatch);
    }

    /// <inheritdoc cref="Streaming.StreamSubscriptions.Remove"/>
    internal void RemoveSubscription(string subscriptionId)
        => _subscriptions.Remove(_transport, subscriptionId);

    /// <summary>
    /// Completes when the connection has ended, with why; never before the client is connected (#281).
    /// </summary>
    internal Task<Exception> ConnectionEnded => _transport?.ConnectionEnded ?? NotConnected.Task;

    private static readonly TaskCompletionSource<Exception> NotConnected = new();

    /// <summary>
    /// Throws if not connected: with what ended the connection if it was lost, and otherwise because the client
    /// was never connected.
    /// </summary>
    /// <remarks>
    /// A client whose broker had closed the connection was told to call ConnectAsync first, which it had (#281).
    /// A lost connection is an <see cref="IOException"/>, as it is for the request that was waiting when it went,
    /// so the same retry applies to both.
    /// </remarks>
    internal void EnsureConnected() => EnsureConnected(_transport);

    private static void EnsureConnected(ISurgewaveTransport? transport)
    {
        if (transport is { ConnectionEnded: { IsCompletedSuccessfully: true, Result: IOException lost } })
        {
            throw Transport.ConnectionLoss.Again(lost);
        }

        if (transport is not { IsConnected: true })
        {
            throw new InvalidOperationException("Client is not connected. Call ConnectAsync first.");
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
            return;

        // A connection being made ends here, so that it does not leave a transport behind this.
        await _disposing.CancelAsync().ConfigureAwait(false);
        await _connecting.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_transport is { } transport)
            {
                _transport = null;
                await transport.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            // Not disposed with the rest: a call that waits for its turn finds the client disposed when it has it.
            _connecting.Release();
        }

        _disposing.Dispose();
    }
}
