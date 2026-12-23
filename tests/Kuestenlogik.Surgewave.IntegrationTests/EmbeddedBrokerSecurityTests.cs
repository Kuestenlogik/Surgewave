using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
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

    /// <summary>
    /// A user of the configuration signs in with every mechanism that is on, also where that is SCRAM alone: there was
    /// no first user then who could have added others. The password may have colons.
    /// </summary>
    [Theory(Timeout = 120_000)]
    [InlineData("PLAIN", SaslMechanism.Plain)]
    [InlineData("SCRAM-SHA-256", SaslMechanism.ScramSha256)]
    [InlineData("SCRAM-SHA-512", SaslMechanism.ScramSha512)]
    public async Task AUserOfTheConfiguration_SignsInWithTheMechanismThatIsOn(string name, SaslMechanism mechanism)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new()
        {
            ["Security:SaslEnabled"] = "true",
            ["Security:SaslMechanisms:0"] = name,
            ["Security:Users:0"] = "admin:word:with:colons",
        });
        ProducerConfig As(string password)
        {
            var config = SignedIn(broker, "admin", password, new ProducerConfig { MessageTimeoutMs = 10_000 });
            config.SaslMechanism = mechanism;
            return config;
        }

        using var admin = new ProducerBuilder<string, string>(As("word:with:colons")).Build();
        var written = await admin.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, ct);
        Assert.Equal(PersistenceStatus.Persisted, written.Status);

        var refused = new TaskCompletionSource<ErrorCode>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var guest = new ProducerBuilder<string, string>(As("word")).SetErrorHandler((_, e) =>
        {
            if (e.Code == ErrorCode.Local_Authentication)
                refused.TrySetResult(e.Code);
        }).Build();
        await Assert.ThrowsAsync<ProduceException<string, string>>(
            () => guest.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, ct));
        Assert.Equal(ErrorCode.Local_Authentication, await refused.Task.WaitAsync(TimeSpan.FromSeconds(10), ct));
    }

    /// <summary>
    /// With the rights of an ordinary application, and nothing beyond them, a client reads and writes its topic in its
    /// group and in a transaction; what else there is in the cluster it neither sees nor changes. Only Produce and Fetch
    /// asked for rights before.
    /// </summary>
    [Fact(Timeout = 120_000)]
    public async Task AnApplicationHasTheRightsItWasGiven_AndNoOthers()
    {
        var ct = TestContext.Current.CancellationToken;
        // Confluent.Kafka has no name for transactional ids, so that rule comes from the file.
        var directory = Directory.CreateTempSubdirectory("surgewave-rights-").FullName;
        var rules = Path.Combine(directory, "acls.txt");
        await File.WriteAllTextAsync(rules, "User:app|*|TransactionalId|Literal|app-tx|Write|Allow\n", ct);
        await using var broker = await StartAsync(new()
        {
            ["Security:SaslEnabled"] = "true",
            ["Security:Users:0"] = "admin:admin-word",
            ["Security:Users:1"] = "app:app-word",
            ["Security:AclEnabled"] = "true",
            ["Security:AclFile"] = rules,
            ["Security:SuperUsers:0"] = "User:admin",
        });
        using var admin = Admin(broker, "admin", "admin-word");
        await admin.CreateTopicsAsync([Topic("orders"), Topic("salaries")]);
        await admin.CreateAclsAsync([
            Allow(ResourceType.Topic, "orders", AclOperation.Read), Allow(ResourceType.Topic, "orders", AclOperation.Write),
            Allow(ResourceType.Group, "app-group", AclOperation.Read),
        ]);

        // What it may: a transaction that writes, and its group reading, with the offset committed.
        using (var producer = Transactional(broker, "app", "app-word", "app-tx"))
        {
            producer.InitTransactions(TimeSpan.FromSeconds(20));
            producer.BeginTransaction();
            await producer.ProduceAsync("orders", new Message<string, string> { Key = "k", Value = "v" }, ct);
            producer.CommitTransaction(TimeSpan.FromSeconds(20));
        }
        using (var consumer = Consumer(broker, "app", "app-word", "app-group"))
        {
            consumer.Subscribe("orders");
            var read = consumer.Consume(TimeSpan.FromSeconds(30));
            Assert.Equal("v", read?.Message.Value);
            consumer.Commit(read);
        }

        // What it may not.
        using var app = Admin(broker, "app", "app-word");
        Assert.Equal(["orders"], app.GetMetadata(TimeSpan.FromSeconds(20)).Topics.Select(t => t.Topic));
        Assert.Equal(["app-group"], (await app.ListConsumerGroupsAsync()).Valid.Select(g => g.GroupId));

        var created = await Assert.ThrowsAsync<CreateTopicsException>(() => app.CreateTopicsAsync([Topic("mine")]));
        Assert.Equal(ErrorCode.TopicAuthorizationFailed, Assert.Single(created.Results).Error.Code);
        // One of two topics is in its reach, but not to be deleted either.
        var deleted = await Assert.ThrowsAsync<DeleteTopicsException>(() => app.DeleteTopicsAsync(["orders", "salaries"]));
        Assert.All(deleted.Results, r => Assert.Equal(ErrorCode.TopicAuthorizationFailed, r.Error.Code));
        var described = await app.DescribeAclsAsync(new AclBindingFilter
        {
            PatternFilter = new() { Type = ResourceType.Any, ResourcePatternType = ResourcePatternType.Any },
            EntryFilter = new() { Operation = AclOperation.Any, PermissionType = AclPermissionType.Any },
        });
        Assert.Empty(described.AclBindings); // Confluent.Kafka does not pass the refusal on.
        await Assert.ThrowsAnyAsync<KafkaException>(() => app.CreateAclsAsync([Allow(ResourceType.Topic, "salaries", AclOperation.Read)]));

        using (var foreign = Consumer(broker, "app", "app-word", "other-group"))
        {
            foreign.Subscribe("orders");
            var refused = Assert.Throws<ConsumeException>(() => foreign.Consume(TimeSpan.FromSeconds(30)));
            Assert.Equal(ErrorCode.GroupAuthorizationFailed, refused.Error.Code);
        }
        using (var fenced = Transactional(broker, "app", "app-word", "other-tx"))
        {
            var refused = Assert.ThrowsAny<KafkaException>(() => fenced.InitTransactions(TimeSpan.FromSeconds(20)));
            Assert.Equal(ErrorCode.TransactionalIdAuthorizationFailed, refused.Error.Code);
        }

        Assert.Equal(["orders", "salaries"], admin.GetMetadata(TimeSpan.FromSeconds(20)).Topics
            .Select(t => t.Topic).Where(t => !t.StartsWith("__", StringComparison.Ordinal)).Order(StringComparer.Ordinal));
        Directory.Delete(directory, recursive: true);

        static TopicSpecification Topic(string name) => new() { Name = name, NumPartitions = 1, ReplicationFactor = 1 };

        static AclBinding Allow(ResourceType type, string name, AclOperation operation) => new()
        {
            Pattern = new() { Type = type, Name = name, ResourcePatternType = ResourcePatternType.Literal },
            Entry = new() { Principal = "User:app", Host = "*", Operation = operation, PermissionType = AclPermissionType.Allow },
        };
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

    private static T SignedIn<T>(SurgewaveRuntime broker, string user, string password, T config) where T : ClientConfig
    {
        config.BootstrapServers = broker.BootstrapServers;
        config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        config.SaslMechanism = SaslMechanism.Plain;
        config.SaslUsername = user;
        config.SaslPassword = password;
        return config;
    }

    private static IAdminClient Admin(SurgewaveRuntime broker, string user, string password)
        => new AdminClientBuilder(SignedIn(broker, user, password, new AdminClientConfig())).Build();

    private static IConsumer<string, string> Consumer(SurgewaveRuntime broker, string user, string password, string group)
        => new ConsumerBuilder<string, string>(SignedIn(broker, user, password, new ConsumerConfig
        {
            GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false,
        })).Build();

    private static IProducer<string, string> Transactional(SurgewaveRuntime broker, string user, string password, string transactionalId)
        => new ProducerBuilder<string, string>(SignedIn(broker, user, password, new ProducerConfig { TransactionalId = transactionalId })).Build();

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
