using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// Who was given access while the broker ran has it after a restart: a SCRAM user added with Kafka's admin client, and
/// a rule added over REST. The broker kept the first in memory alone, and wrote the second to its file only when it
/// came over another API.
/// </summary>
[Trait("Category", "Integration")]
public sealed class AccessOutlivesTheBrokerTests
{
    [Fact(Timeout = 240_000)]
    public async Task AUserAndItsRightsAreThereAfterARestart()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);
        string[] settings =
        [
            "--Surgewave:Connect:Enabled=false",
            "--Surgewave:Security:SaslEnabled=true",
            "--Surgewave:Security:SaslMechanisms:0=PLAIN", "--Surgewave:Security:SaslMechanisms:1=SCRAM-SHA-512",
            "--Surgewave:Security:Users:0=admin:admin-word",
            $"--Surgewave:Security:ScramCredentialsFile={Path.Combine(dataDir, "access", "scram")}",
            "--Surgewave:Security:AclEnabled=true", "--Surgewave:Security:SuperUsers:0=User:admin",
            $"--Surgewave:Security:AclFile={Path.Combine(dataDir, "acls.txt")}",
        ];

        try
        {
            await using (var first = await BrokerProcess.StartAsync(dataDir, ct, settings))
            {
                using var admin = new AdminClientBuilder(SignedIn(first, "admin", "admin-word", SaslMechanism.Plain)).Build();
                await admin.CreateTopicsAsync([new TopicSpecification { Name = "orders", NumPartitions = 1, ReplicationFactor = 1 }]);
                await admin.AlterUserScramCredentialsAsync(
                [
                    new UserScramCredentialUpsertion
                    {
                        User = "shop", Password = "shop-word"u8.ToArray(),
                        ScramCredentialInfo = new ScramCredentialInfo { Mechanism = ScramMechanism.ScramSha512, Iterations = 4096 },
                    },
                ]);

                using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{first.RestPort}") };
                http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String("admin:admin-word"u8));
                using var added = await http.PostAsJsonAsync("/v3/acls", new
                {
                    acls = new[]
                    {
                        new
                        {
                            principal = "User:shop", host = "*", resourceType = "ACL_TOPIC", resourceName = "orders",
                            patternType = "LITERAL", operation = "WRITE", permission = "ALLOW",
                        },
                    },
                }, ct);
                Assert.True(added.IsSuccessStatusCode, await added.Content.ReadAsStringAsync(ct) + first.Dump());
                await ProduceAsync(first, ct);
            }

            await using var second = await BrokerProcess.StartAsync(dataDir, ct, settings);
            await ProduceAsync(second, ct);
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static async Task ProduceAsync(BrokerProcess broker, CancellationToken ct)
    {
        using var producer = new ProducerBuilder<Null, string>(
            new ProducerConfig(SignedIn(broker, "shop", "shop-word", SaslMechanism.ScramSha512)) { MessageTimeoutMs = 20_000 }).Build();
        try
        {
            await producer.ProduceAsync("orders", new Message<Null, string> { Value = "v" }, ct);
        }
        catch (ProduceException<Null, string> ex)
        {
            Assert.Fail($"{ex.Error}\n{broker.Dump()}");
        }
    }

    private static ClientConfig SignedIn(BrokerProcess broker, string user, string password, SaslMechanism mechanism) => new()
    {
        BootstrapServers = broker.BootstrapServers,
        SecurityProtocol = SecurityProtocol.SaslPlaintext,
        SaslMechanism = mechanism,
        SaslUsername = user,
        SaslPassword = password,
    };
}
