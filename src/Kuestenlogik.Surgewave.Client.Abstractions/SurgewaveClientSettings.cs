using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client.Abstractions;

/// <summary>What a <see cref="SurgewaveClientBuilder"/> was told, as an <see cref="ISurgewaveClientProvider"/> gets it.</summary>
public sealed class SurgewaveClientSettings
{
    /// <summary>The brokers to connect to first, as <c>host:port</c> separated by commas.</summary>
    public required string BootstrapServers { get; init; }

    /// <summary>The protocol, or <see cref="ProtocolType.Auto"/> to find out.</summary>
    public ProtocolType Protocol { get; init; } = ProtocolType.Auto;

    /// <summary>What the client calls itself.</summary>
    public string? ClientId { get; init; }

    /// <summary>The transport of the native protocol.</summary>
    public SurgewaveTransportType Transport { get; init; } = SurgewaveTransportType.Auto;

    /// <summary>How long to try for a connection; the client's default where null.</summary>
    public TimeSpan? ConnectTimeout { get; init; }

    /// <summary>The client certificate and the trusted CA, where the connection is to use TLS.</summary>
    public SslOptions? Ssl { get; init; }

    /// <summary>The credentials, where the client has to authenticate.</summary>
    public SaslOptions? Sasl { get; init; }
}
