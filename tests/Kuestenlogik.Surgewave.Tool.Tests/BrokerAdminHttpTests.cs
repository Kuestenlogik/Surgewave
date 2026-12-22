using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Cli.Commands;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Tool.Tests;

/// <summary>
/// A command that is given no broker URL asked over HTTPS, which the brokers of a release do not serve until they are
/// given a certificate: every such command failed on one (#284).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class BrokerAdminHttpTests
{
    [Fact]
    public async Task ABrokerWithoutTls_IsAskedOverHttp()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var answering = AnswerAsync(listener, async stream =>
        {
            // As Kestrel answers a TLS handshake on a cleartext endpoint.
            await stream.ReadAtLeastAsync(new byte[1], 1);
            await stream.WriteAsync("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n"u8.ToArray());
        });

        Assert.Equal($"http://127.0.0.1:{port}/", BrokerAdminHttp.Endpoint("127.0.0.1", port).ToString());
        await answering;
    }

    [Fact]
    public async Task ABrokerWithTls_IsAskedOverHttps()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var key = RSA.Create(2048);
        using var selfSigned = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1)
            .CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        using var certificate = X509CertificateLoader.LoadPkcs12(selfSigned.Export(X509ContentType.Pkcs12), password: null);
        var answering = AnswerAsync(listener, async stream =>
        {
            await using var tls = new SslStream(stream);
            await tls.AuthenticateAsServerAsync(certificate);
        });

        Assert.Equal($"https://127.0.0.1:{port}/", BrokerAdminHttp.Endpoint("127.0.0.1", port).ToString());
        await answering;
    }

    [Fact]
    public void ABrokerThatIsNotThere_IsNamedInFull() =>
        Assert.Equal(Uri.UriSchemeHttp, BrokerAdminHttp.Endpoint("127.0.0.1", TestPorts.Reserve()).Scheme);

    private static Task AnswerAsync(TcpListener listener, Func<NetworkStream, Task> answer) => Task.Run(async () =>
    {
        using var client = await listener.AcceptTcpClientAsync(TestContext.Current.CancellationToken);
        await answer(client.GetStream());
    });
}
