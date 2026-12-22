using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Broker.Health;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using BrokerEndpoints = Kuestenlogik.Surgewave.Broker.Hosting.BrokerEndpoints;

namespace Kuestenlogik.Surgewave.Broker.EmbeddedConnect;

/// <summary>
/// The HTTP endpoints of the brokers for each other (#282): a broker registers its own beside its client listeners, and
/// finds those of another in the cluster's metadata.
/// </summary>
internal static class PeerHttpEndpoints
{
    // Kafka's SecurityProtocol, as in the registration.
    private const short Plaintext = 0;
    private const short Ssl = 1;

    /// <summary>
    /// The endpoints this broker registers: the one that serves REST and, where gRPC is on another one because neither
    /// has TLS, that. Read after <see cref="BrokerEndpoints.Apply"/>.
    /// </summary>
    public static IReadOnlyList<ListenerSpec> Advertised(BrokerConfig config, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(configuration);

        var url = configuration[BrokerEndpoints.GrpcUrlKey] ?? "";
        var tls = url.StartsWith("https://", StringComparison.OrdinalIgnoreCase);
        var port = int.TryParse(url[(url.LastIndexOf(':') + 1)..].TrimEnd('/'), out var bound) ? bound : config.GrpcPort;

        var endpoints = new List<ListenerSpec> { new(BrokerConfig.HttpListenerName, config.Host, port, tls ? Ssl : Plaintext) };
        if (!tls && BrokerEndpoints.CleartextGrpcPort(configuration) is { } grpc)
            endpoints.Add(new ListenerSpec(BrokerConfig.GrpcListenerName, config.Host, grpc, Plaintext));
        return endpoints;
    }

    /// <summary>
    /// Where <paramref name="broker"/> serves REST, or gRPC with <paramref name="grpc"/>; null when it registered no
    /// such endpoint, as a broker of a version before this one.
    /// </summary>
    public static Uri? Of(BrokerNode broker, bool grpc)
    {
        ArgumentNullException.ThrowIfNull(broker);

        var http = Find(broker, BrokerConfig.HttpListenerName);
        // With TLS the one endpoint serves both.
        var endpoint = grpc ? Find(broker, BrokerConfig.GrpcListenerName) ?? (http?.SecurityProtocol == Ssl ? http : null) : http;
        return endpoint is null
            ? null
            : new UriBuilder(endpoint.SecurityProtocol == Ssl ? Uri.UriSchemeHttps : Uri.UriSchemeHttp, endpoint.Host, endpoint.Port).Uri;
    }

    private static ListenerSpec? Find(BrokerNode broker, string name) =>
        broker.Listeners.FirstOrDefault(l => string.Equals(l.Name, name, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// The client a broker calls another one's endpoints with. It trusts what the host trusts, this broker's own
    /// certificate — one certificate for all brokers is common, and self-signed no store has it — and certificates of
    /// the cluster's CA, <c>Surgewave:InterBrokerCaCertificatePath</c>, for the name they were issued to.
    /// </summary>
    public static HttpClient CreateClient(BrokerConfig config, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(configuration);

#pragma warning disable CA2000 // The handler is the client's; the certificates live as long as the process.
        var own = HealthProbe.ConfiguredCertificate(configuration);
        var clusterCa = string.IsNullOrEmpty(config.InterBrokerCaCertificatePath)
            ? null
            : X509CertificateLoader.LoadCertificateFromFile(config.InterBrokerCaCertificatePath);
        var handler = new SocketsHttpHandler
        {
            // The broker's own traffic: no proxy of the environment, no redirect to elsewhere, no state between callers.
            UseProxy = false,
            AllowAutoRedirect = false,
            UseCookies = false,
            ConnectTimeout = TimeSpan.FromSeconds(5),
        };
        handler.SslOptions.RemoteCertificateValidationCallback =
            (_, presented, chain, errors) => IsTrusted(presented, chain, errors, own, clusterCa);
        // An answer is waited for as long as the caller waits: a chat's stream has no end of its own.
        return new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
#pragma warning restore CA2000
    }

    internal static bool IsTrusted(
        X509Certificate? presented, X509Chain? chain, SslPolicyErrors errors, X509Certificate2? own, X509Certificate2? clusterCa)
    {
        if (errors == SslPolicyErrors.None)
            return true;
        if (presented is null)
            return false;
        if (own is not null && presented.GetRawCertData().AsSpan().SequenceEqual(own.RawDataMemory.Span))
            return true;
        if (clusterCa is null || errors != SslPolicyErrors.RemoteCertificateChainErrors)
            return false;

        using var ofTheCluster = new X509Chain();
        ofTheCluster.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        ofTheCluster.ChainPolicy.CustomTrustStore.Add(clusterCa);
        ofTheCluster.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        if (chain is not null)
            ofTheCluster.ChainPolicy.ExtraStore.AddRange(chain.ChainPolicy.ExtraStore);
        using var certificate = X509CertificateLoader.LoadCertificate(presented.GetRawCertData());
        return ofTheCluster.Build(certificate);
    }
}
