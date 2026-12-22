using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Confluent.Kafka;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// An embedded broker is the broker application's (#206): what the section of the host's configuration says of access
/// rules and TLS holds for a Kafka client. The switches were there before and did nothing: the handlers of the embedded
/// broker were made without an authenticator and without an authorizer.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class EmbeddedBrokerSecurityTests
{
    [Fact(Timeout = 120_000)]
    public async Task AccessRulesOfTheSection_HoldForTheUserOfTheConnection()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new()
        {
            ["Security:SaslEnabled"] = "true",
            ["Security:Users:0"] = "admin:admin-word",
            ["Security:Users:1"] = "guest:guest-word",
            ["Security:AclEnabled"] = "true",
            ["Security:AllowIfNoAclFound"] = "false",
            ["Security:SuperUsers:0"] = "User:admin",
        });

        using var admin = Producer(broker, "admin", "admin-word");
        var written = await admin.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, cancellationToken);
        Assert.Equal(PersistenceStatus.Persisted, written.Status);

        using var guest = Producer(broker, "guest", "guest-word");
        var refused = await Assert.ThrowsAsync<ProduceException<string, string>>(
            () => guest.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, cancellationToken));
        Assert.Equal(ErrorCode.TopicAuthorizationFailed, refused.Error.Code);
    }

    [Fact(Timeout = 120_000)]
    public async Task TheCertificateOfTheSection_IsTheListeners()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var directory = Directory.CreateTempSubdirectory("surgewave-embedded-tls-").FullName;
        try
        {
            var certificate = Path.Combine(directory, "broker.pfx");
            var authority = Path.Combine(directory, "ca.pem");
            await WriteCertificateAsync(certificate, authority, cancellationToken);

            await using var broker = await StartAsync(new()
            {
                ["Security:TlsEnabled"] = "true",
                ["Security:CertificatePath"] = certificate,
                ["Security:CertificatePassword"] = "word",
            });

            using var producer = new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = broker.BootstrapServers,
                SecurityProtocol = SecurityProtocol.Ssl,
                SslCaLocation = authority,
                MessageTimeoutMs = 20_000,
            }).Build();
            var written = await producer.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, cancellationToken);
            Assert.Equal(PersistenceStatus.Persisted, written.Status);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static Task<SurgewaveRuntime> StartAsync(Dictionary<string, string?> settings)
    {
        // The host calls its section as it likes.
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(settings.Select(s => KeyValuePair.Create($"Node:Broker:{s.Key}", s.Value)))
            .Build();
        return SurgewaveRuntime.CreateBuilder()
            .WithConfiguration(configuration.GetSection("Node:Broker"))
            .Build()
            .StartAsync(TestContext.Current.CancellationToken);
    }

    private static IProducer<string, string> Producer(SurgewaveRuntime broker, string user, string password)
        => new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = broker.BootstrapServers,
            SecurityProtocol = SecurityProtocol.SaslPlaintext,
            SaslMechanism = SaslMechanism.Plain,
            SaslUsername = user,
            SaslPassword = password,
            MessageTimeoutMs = 20_000,
        }).Build();

    private static async Task WriteCertificateAsync(string certificatePath, string authorityPath, CancellationToken cancellationToken)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        await File.WriteAllBytesAsync(certificatePath, certificate.Export(X509ContentType.Pfx, "word"), cancellationToken);
        await File.WriteAllTextAsync(authorityPath, certificate.ExportCertificatePem(), cancellationToken);
    }
}
