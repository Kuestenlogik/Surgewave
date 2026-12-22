using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Fluent builder for creating Surgewave clients with protocol selection.
/// </summary>
/// <example>
/// <code>
/// // Auto-detect protocol (tries Surgewave Native first)
/// await using var client = await SurgewaveClient.Create("localhost:9092")
///     .WithClientId("my-app")
///     .BuildAsync();
///
/// // Explicit Surgewave Native protocol
/// await using var client = await SurgewaveClient.Create("localhost:9092")
///     .UseSurgewaveProtocol()
///     .BuildAsync();
///
/// // Explicit Kafka protocol
/// await using var client = await SurgewaveClient.Create("localhost:9092")
///     .UseKafkaProtocol()
///     .BuildAsync();
/// </code>
/// </example>
public sealed class SurgewaveClientBuilder
{
    private readonly string _bootstrapServers;
    private ProtocolType _protocol = ProtocolType.Auto;
    private string? _clientId;
    private SurgewaveTransportType _transport = SurgewaveTransportType.Auto;
    private TimeSpan? _connectTimeout;
    private SslOptions? _ssl;
    private SaslOptions? _sasl;

    /// <summary>
    /// Describes a client. The same as <c>SurgewaveClient.Create</c>, for a library that references
    /// <c>Kuestenlogik.Surgewave.Client.Abstractions</c> alone (#115).
    /// </summary>
    /// <param name="bootstrapServers">The brokers to connect to first, as <c>host:port</c> separated by commas.</param>
    public SurgewaveClientBuilder(string bootstrapServers)
    {
        if (string.IsNullOrWhiteSpace(bootstrapServers))
            throw new ArgumentException("Bootstrap servers are required", nameof(bootstrapServers));

        _bootstrapServers = bootstrapServers;
    }

    /// <summary>
    /// Use Surgewave Native protocol for maximum performance.
    /// Only works when connecting to a Surgewave broker.
    /// </summary>
    public SurgewaveClientBuilder UseSurgewaveProtocol()
    {
        _protocol = ProtocolType.SurgewaveNative;
        return this;
    }

    /// <summary>
    /// Use Kafka-compatible protocol.
    /// Use when connecting to real Kafka clusters or for compatibility.
    /// </summary>
    public SurgewaveClientBuilder UseKafkaProtocol()
    {
        _protocol = ProtocolType.Kafka;
        return this;
    }

    /// <summary>
    /// Auto-detect the best protocol based on broker capabilities.
    /// Tries Surgewave Native first, falls back to Kafka if not supported.
    /// This is the default behavior.
    /// </summary>
    public SurgewaveClientBuilder UseAutoDetect()
    {
        _protocol = ProtocolType.Auto;
        return this;
    }

    /// <summary>
    /// Set the client ID for identification.
    /// </summary>
    public SurgewaveClientBuilder WithClientId(string clientId)
    {
        _clientId = clientId;
        return this;
    }

    /// <summary>
    /// Set the transport type for Surgewave Native protocol.
    /// Has no effect when using Kafka protocol.
    /// </summary>
    public SurgewaveClientBuilder WithTransport(SurgewaveTransportType transport)
    {
        _transport = transport;
        return this;
    }

    /// <summary>
    /// How long the client, and every producer and consumer it creates, tries for a connection over all attempts and
    /// brokers before giving up with a <see cref="BrokerUnreachableException"/>. Default: 1 minute.
    /// Has no effect when using Kafka protocol.
    /// </summary>
    public SurgewaveClientBuilder WithConnectTimeout(TimeSpan timeout)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(timeout, TimeSpan.FromHours(1));
        _connectTimeout = timeout;
        return this;
    }

    /// <summary>
    /// Configure mTLS client-cert authentication. Both <paramref name="certificatePem"/>
    /// and <paramref name="privateKeyPem"/> are PEM-encoded strings; the
    /// passphrase decrypts an encrypted PKCS#8 key when present. The
    /// optional CA certificate pins the server's trust anchor (private
    /// PKI). Currently honoured only by the Kafka-protocol client; the
    /// native Surgewave client throws <see cref="NotSupportedException"/>
    /// if mTLS is requested — TLS support there is a follow-up slice.
    /// </summary>
    public SurgewaveClientBuilder WithSslPem(
        string certificatePem,
        string privateKeyPem,
        string? passphrase = null,
        string? caCertificatePem = null,
        bool allowSelfSigned = false)
    {
        _ssl = new SslOptions
        {
            CertificatePem = certificatePem,
            PrivateKeyPem = privateKeyPem,
            Passphrase = passphrase,
            CaCertificatePem = caCertificatePem,
            AllowSelfSigned = allowSelfSigned,
        };
        return this;
    }

    /// <summary>
    /// Configure SASL authentication. Sent during the Kafka SASL
    /// handshake (<c>SaslHandshakeRequest</c> + <c>SaslAuthenticateRequest</c>)
    /// before any produce/fetch frame. <see cref="SaslMechanism.Plain"/>
    /// is implemented today; SCRAM and OAUTHBEARER are reserved for
    /// follow-up slices and throw at handshake time.
    /// </summary>
    public SurgewaveClientBuilder WithSasl(SaslMechanism mechanism, string username, string password)
    {
        _sasl = new SaslOptions
        {
            Mechanism = mechanism,
            Username = username,
            Password = password,
        };
        return this;
    }

    /// <summary>
    /// What makes the clients. Unset, it is the one of the package <c>Kuestenlogik.Surgewave.Client</c>, which the application has to
    /// have.
    /// </summary>
    public static ISurgewaveClientProvider? Provider { get; set; }

    /// <summary>
    /// Build the client asynchronously.
    /// For Auto protocol, this will attempt to detect the best protocol.
    /// The returned client is already connected.
    /// </summary>
    /// <exception cref="InvalidOperationException">The application has no client: <see cref="Provider"/> is unset and
    /// the package <c>Kuestenlogik.Surgewave.Client</c> is missing.</exception>
    public Task<ISurgewaveClient> BuildAsync(CancellationToken cancellationToken = default)
        => (Provider ?? (_shipped ??= FindShipped())).ConnectAsync(new SurgewaveClientSettings
        {
            BootstrapServers = _bootstrapServers,
            Protocol = _protocol,
            ClientId = _clientId,
            Transport = _transport,
            ConnectTimeout = _connectTimeout,
            Ssl = _ssl,
            Sasl = _sasl,
        }, cancellationToken);

    private static ISurgewaveClientProvider? _shipped;

    // By name, so that this assembly does not need the client's. The name is a constant in the call: that is what keeps
    // the type in an application that is published trimmed.
    private static ISurgewaveClientProvider FindShipped()
    {
        var type = Type.GetType("Kuestenlogik.Surgewave.Client.SurgewaveClientProvider, Kuestenlogik.Surgewave.Client")
            ?? throw new InvalidOperationException(
                "No Surgewave client is there to connect with. Add the package 'Kuestenlogik.Surgewave.Client' to the application, or set SurgewaveClientBuilder.Provider.");
        return (ISurgewaveClientProvider)Activator.CreateInstance(type)!;
    }
}
