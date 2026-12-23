using Kuestenlogik.Surgewave.Broker.Native.Access;
using Kuestenlogik.Surgewave.Broker.Native.Streaming;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Broker.Native.Handlers;

/// <summary>
/// Context passed to native request handlers. One instance is reused across a connection's requests, which is what
/// makes dispatch allocation-free (#83) — previously every request allocated a context, a closure display class and
/// two delegates. Only <see cref="Header"/> changes between requests. A request that waits keeps the context it
/// began with, and the requests carried out beside it get another one (#310).
/// Handlers must therefore not read <see cref="Header"/> from anything that outlives HandleAsync;
/// copy what you need first.
/// </summary>
public sealed class NativeRequestContext
{
    private readonly NativeConnectionResponder _responder;

    internal NativeRequestContext(
        NativeConnectionResponder responder,
        BrokerConfig config,
        StreamSubscriptionManager? subscriptionManager,
        CancellationToken waitsOver = default,
        string? listener = null,
        NativeCaller? caller = null)
    {
        Caller = caller ?? new NativeCaller(NativeAuthorization.None, "unknown");
        _responder = responder;
        Config = config;
        SubscriptionManager = subscriptionManager;
        WaitsOver = waitsOver;
        Listener = listener;
    }

    /// <summary>The client whose requests these are, and what it may do.</summary>
    internal NativeCaller Caller { get; }

    /// <summary>
    /// The name of the further client listener the connection came in on (#273), which decides the addresses its
    /// client is told for the brokers; <c>null</c> for the broker's own listener.
    /// </summary>
    public string? Listener { get; }

    /// <summary>
    /// Cancelled when a request that waits for something is to stop waiting: the client has sent its last request or
    /// the broker stops (#256). What there is by then is the answer.
    /// </summary>
    public CancellationToken WaitsOver { get; }

    /// <summary>Header of the request currently being processed. Changes per request.</summary>
    public SurgewaveRequestHeader Header { get; private set; }

    /// <summary>Configuration of the broker.</summary>
    public BrokerConfig Config { get; }

    /// <summary>Whether answers to this client may be compressed.</summary>
    public bool ClientSupportsCompression => _responder.ClientSupportsCompression;

    /// <summary>
    /// Per-connection subscription manager for push streaming.
    /// Null if streaming is not enabled or the connection hasn't been upgraded.
    /// </summary>
    public StreamSubscriptionManager? SubscriptionManager { get; }

    internal void SetHeader(in SurgewaveRequestHeader header) => Header = header;

    /// <summary>Answers the request.</summary>
    public Task SendResponseAsync(uint requestId, SurgewaveOpCode opCode, SurgewaveErrorCode errorCode,
        ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
        => _responder.SendResponseAsync(requestId, opCode, errorCode, payload, cancellationToken);

    /// <summary>Answers the request with an error.</summary>
    public Task SendErrorAsync(uint requestId, SurgewaveOpCode opCode, SurgewaveErrorCode errorCode,
        string message, CancellationToken cancellationToken)
        => _responder.SendErrorAsync(requestId, opCode, errorCode, message, cancellationToken);
}
