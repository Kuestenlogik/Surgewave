using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The certificate of the client listener as PEM files, the form in which certbot and cert-manager write it and a
/// Kubernetes TLS secret holds it (#284); a PFX before.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class TlsHandlerTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-tls-").FullName;

    [Fact]
    public async Task APemCertificateIsServedWithTheChainOfItsFile()
    {
        using var authority = Issue("CN=authority", issuer: null);
        using var intermediate = Issue("CN=intermediate", authority);
        using var server = Issue("CN=broker", intermediate, authorityCertificate: false);
        var config = new SecurityConfig
        {
            TlsEnabled = true,
            CertificatePath = Write("tls.crt", server.ExportCertificatePem() + "\n" + intermediate.ExportCertificatePem()),
            CertificateKeyPath = Write("tls.key", server.GetECDsaPrivateKey()!.ExportPkcs8PrivateKeyPem()),
        };

        // A client that knows the authority alone: it needs the intermediate certificate from the broker.
        Assert.Equal("CN=broker", await SubjectSeenByAClientOfAsync(authority, config));
    }

    [Fact]
    public async Task APfxIsServedAsBefore()
    {
        using var authority = Issue("CN=authority", issuer: null);
        using var server = Issue("CN=broker", authority, authorityCertificate: false);
        var file = Path.Combine(_directory, "broker.pfx");
        await File.WriteAllBytesAsync(file, server.Export(X509ContentType.Pkcs12, "changeit"), TestContext.Current.CancellationToken);
        var config = new SecurityConfig { TlsEnabled = true, CertificatePath = file, CertificatePassword = "changeit" };

        Assert.Equal("CN=broker", await SubjectSeenByAClientOfAsync(authority, config));
    }

    private static async Task<string?> SubjectSeenByAClientOfAsync(X509Certificate2 authority, SecurityConfig config)
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        using var handler = new TlsHandler(config);
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var client = new TcpClient();
        await client.ConnectAsync((IPEndPoint)listener.LocalEndpoint, cancellationToken);
        using var accepted = await listener.AcceptTcpClientAsync(cancellationToken);

        var serving = handler.AuthenticateAsServerAsync(accepted.GetStream(), cancellationToken);
        await using var tls = new SslStream(client.GetStream());
        await tls.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
        {
            TargetHost = "broker",
            CertificateChainPolicy = new X509ChainPolicy
            {
                TrustMode = X509ChainTrustMode.CustomRootTrust,
                CustomTrustStore = { authority },
                RevocationMode = X509RevocationMode.NoCheck,
                DisableCertificateDownloads = true,
            },
        }, cancellationToken);
        await using var served = await serving;
        return tls.RemoteCertificate?.Subject;
    }

    private static X509Certificate2 Issue(string subject, X509Certificate2? issuer, bool authorityCertificate = true)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest(subject, key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(authorityCertificate, false, 0, true));
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("broker");
        request.CertificateExtensions.Add(names.Build());
        var from = DateTimeOffset.UtcNow.AddDays(-1);
        if (issuer is null)
            return request.CreateSelfSigned(from, from.AddDays(30));
        using var issued = request.Create(issuer, from, from.AddDays(29), RandomNumberGenerator.GetBytes(8));
        return issued.CopyWithPrivateKey(key);
    }

    private string Write(string name, string content)
    {
        var path = Path.Combine(_directory, name);
        File.WriteAllText(path, content);
        return path;
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);
}
