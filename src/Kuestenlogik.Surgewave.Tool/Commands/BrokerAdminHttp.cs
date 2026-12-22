using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;

namespace Kuestenlogik.Surgewave.Cli.Commands;

/// <summary>
/// Factory for HttpClients that talk to the broker's admin REST API.
/// The API runs on the Kestrel port (default 9093, over HTTPS where the broker has <c>Surgewave:GrpcUseTls</c>,
/// see <see cref="Endpoint"/>) — NOT on the Kafka
/// bootstrap port. The previous per-command pattern built
/// <c>http://{host}:{kafka-port}</c>, which never reached the API at all.
/// For loopback hosts the (self-signed) dev certificate is accepted; remote
/// hosts get full certificate validation.
/// </summary>
public static class BrokerAdminHttp
{
    /// <summary>Default Kestrel port of the broker admin API.</summary>
    public const int DefaultApiPort = 9093;

    /// <summary>
    /// The address of the REST endpoint of the broker at <paramref name="host"/>, for a command that was given no URL:
    /// <c>https</c> where the port answers a TLS handshake, <c>http</c> otherwise (#284). A published broker serves it
    /// without TLS until it is given a certificate, one started with <c>dotnet run</c> with the development
    /// certificate, and only the port knows which it is. A URL that is named is taken as it is, never asked.
    /// </summary>
    public static Uri Endpoint(string host, int apiPort = DefaultApiPort) =>
        new($"{(ServesTls(host, apiPort) ? Uri.UriSchemeHttps : Uri.UriSchemeHttp)}://{host}:{apiPort}");

    private static bool ServesTls(string host, int port)
    {
        try
        {
            using var client = new TcpClient();
            if (!client.ConnectAsync(host.Trim('[', ']'), port).Wait(TimeSpan.FromSeconds(3)))
                return false;
            client.ReceiveTimeout = client.SendTimeout = 3000;
            // Whether there is TLS is all that is asked: the request that follows checks the certificate.
#pragma warning disable CA5359
            using var tls = new SslStream(client.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
#pragma warning restore CA5359
            tls.AuthenticateAsClient(host);
            return true;
        }
        catch (Exception ex) when (ex is AggregateException or SocketException or IOException or AuthenticationException)
        {
            return false;
        }
    }

    /// <summary>
    /// Creates a client for the admin REST API of the broker at
    /// <paramref name="bootstrapHost"/>. The bootstrap port is intentionally
    /// ignored — the admin API always runs on the Kestrel port.
    /// </summary>
    public static HttpClient Create(string bootstrapHost, int apiPort = DefaultApiPort)
    {
#pragma warning disable CA2000 // Ownership is transferred to the HttpClient via disposeHandler:true
        var handler = new HttpClientHandler
        {
            CheckCertificateRevocationList = true
        };
#pragma warning restore CA2000
        if (IsLoopback(bootstrapHost))
        {
            handler.ServerCertificateCustomValidationCallback =
                HttpClientHandler.DangerousAcceptAnyServerCertificateValidator;
        }

        // disposeHandler: true — the handler belongs to the client and is disposed with it.
        return new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = Endpoint(bootstrapHost, apiPort),
            Timeout = TimeSpan.FromSeconds(30)
        };
    }

    /// <summary>
    /// Creates a client for the broker's REST interface at <paramref name="baseAddress"/>, as <c>--broker-url</c>
    /// names it, with <paramref name="timeout"/> per request. The development certificate of a loopback host is
    /// accepted, as above.
    /// </summary>
    public static HttpClient Create(Uri baseAddress, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(baseAddress);
#pragma warning disable CA2000 // Ownership is transferred to the HttpClient via disposeHandler:true
        var handler = new HttpClientHandler
        {
            CheckCertificateRevocationList = true
        };
#pragma warning restore CA2000
        if (IsLoopback(baseAddress.Host))
        {
            handler.ServerCertificateCustomValidationCallback =
                HttpClientHandler.DangerousAcceptAnyServerCertificateValidator;
        }

        return new HttpClient(handler, disposeHandler: true) { BaseAddress = baseAddress, Timeout = timeout };
    }

    private static bool IsLoopback(string host) =>
        string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase)
        || host == "127.0.0.1"
        || host == "::1"
        || host == "[::1]";
}
