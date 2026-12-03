using System.Net.Http.Json;
using System.Text.Json;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The calls that got their REST form with the rule that every call has one (#347) answer over REST on the shipped
/// broker: the admin, quota, security and schema registry services, and the two server streams. That each call has
/// a rule is held by <c>EveryRpcHasItsHttpFormTests</c>; that the broker serves the rules — the route is mapped once,
/// reaches the service, and the request is bound from path, query and body — only the real host can show.
/// </summary>
[Trait("Category", "Integration")]
public sealed class EveryServiceAnswersOverRestTests
{
    private const string Schema = """{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}""";

    [Fact(Timeout = 180_000)]
    public async Task TheServicesAnswerOverRest()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);

        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct, "--Surgewave:AutoCreateTopics=true");
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };

            async Task<JsonElement> AnsweredAsync(HttpMethod verb, string path, object? body = null, bool refused = false)
            {
                using var request = new HttpRequestMessage(verb, path);
                if (body is not null)
                    request.Content = JsonContent.Create(body);
                using var answer = await http.SendAsync(request, ct);
                var text = await answer.Content.ReadAsStringAsync(ct);
                Assert.True(answer.IsSuccessStatusCode, $"{verb} {path} answered {(int)answer.StatusCode}: {text}\n{broker.Dump()}");
                using var json = JsonDocument.Parse(text);

                // A call that was refused says so in its status, with 200.
                if (!refused && json.RootElement.TryGetProperty("status", out var status) && status.TryGetProperty("errorCode", out var error))
                    Assert.True(error.ToString() is "NONE" or "0", $"{verb} {path} was refused: {text}\n{broker.Dump()}");
                return json.RootElement.Clone();
            }

            // Admin.
            var info = await AnsweredAsync(HttpMethod.Get, "/v3/broker");
            Assert.Equal("127.0.0.1", info.GetProperty("host").GetString());
            await AnsweredAsync(HttpMethod.Post, "/v3/topics", new { topic = "orders", num_partitions = 2, replication_factor = 1 });
            var partition = await AnsweredAsync(HttpMethod.Get, "/v3/topics/orders/partitions/1");
            Assert.Equal(1, partition.GetProperty("partitionInfo").GetProperty("partitionId").GetInt32());
            var elections = await AnsweredAsync(HttpMethod.Post, "/v3/elections",
                new { partitions = new[] { new { topic = "orders", partition = 0 } } });
            Assert.Equal(1, elections.GetProperty("results").GetArrayLength());

            // Quotas: what is set over REST is what is read over REST.
            await AnsweredAsync(HttpMethod.Put, "/v3/quotas/config", new { enabled = true, producer_bytes_per_second = 4096 });
            var quotas = await AnsweredAsync(HttpMethod.Get, "/v3/quotas/config");
            Assert.Equal(4096, quotas.GetProperty("producerBytesPerSecond").GetInt64());
            Assert.True((await AnsweredAsync(HttpMethod.Get, "/v3/quotas/clients")).TryGetProperty("clients", out _));
            // The client of the path is the one that is asked for: none has produced or fetched yet.
            var unknown = await AnsweredAsync(HttpMethod.Get, "/v3/quotas/clients/a-client", refused: true);
            Assert.Equal("a-client", unknown.GetProperty("clientId").GetString());
            Assert.Contains("a-client", unknown.GetProperty("status").GetProperty("errorMessage").GetString(), StringComparison.Ordinal);

            // Security. This broker has no ACLs — security is off — and says so for each ACL and each filter of the
            // body, which is how many it was sent.
            var acl = new
            {
                resource_type = "ACL_TOPIC", resource_name = "orders", pattern_type = "LITERAL",
                principal = "User:a", host = "*", operation = "READ", permission = "ALLOW",
            };
            var createdAcls = await AnsweredAsync(HttpMethod.Post, "/v3/acls", new { acls = new[] { acl, acl } }, refused: true);
            Assert.All(createdAcls.GetProperty("results").EnumerateArray(), SecurityIsOff);
            Assert.Equal(2, createdAcls.GetProperty("results").GetArrayLength());
            await AnsweredAsync(HttpMethod.Get, "/v3/acls?filter.resource_type=ACL_TOPIC&filter.resource_name=orders");
            var deletedAcls = await AnsweredAsync(HttpMethod.Post, "/v3/acls/delete", new { filters = new[] { acl } }, refused: true);
            SecurityIsOff(Assert.Single(deletedAcls.GetProperty("results").EnumerateArray()));

            // Schema registry.
            const string Registry = "/v3/schema-registry";
            Assert.Contains("AVRO",
                (await AnsweredAsync(HttpMethod.Get, $"{Registry}/schemas/types")).GetProperty("types").EnumerateArray().Select(t => t.GetString()));
            var registered = await AnsweredAsync(HttpMethod.Post, $"{Registry}/subjects/orders-value/versions",
                new { schema = Schema, schema_type = "AVRO" });
            var id = registered.GetProperty("id").GetInt32();
            Assert.Equal(1, registered.GetProperty("version").GetInt32());
            Assert.Equal(["orders-value"],
                (await AnsweredAsync(HttpMethod.Get, $"{Registry}/subjects")).GetProperty("subjects").EnumerateArray().Select(s => s.GetString()));
            Assert.Equal([1],
                (await AnsweredAsync(HttpMethod.Get, $"{Registry}/subjects/orders-value/versions")).GetProperty("versions").EnumerateArray().Select(v => v.GetInt32()));
            Assert.Equal(id, (await AnsweredAsync(HttpMethod.Get, $"{Registry}/subjects/orders-value/versions/1")).GetProperty("id").GetInt32());
            Assert.Equal(Schema, (await AnsweredAsync(HttpMethod.Get, $"{Registry}/schemas/ids/{id}")).GetProperty("schema").GetString());
            var compatible = await AnsweredAsync(HttpMethod.Post, $"{Registry}/compatibility/subjects/orders-value/versions/1",
                new { schema = Schema, schema_type = "AVRO" });
            Assert.True(compatible.GetProperty("isCompatible").GetBoolean());

            // The level of one subject and of the registry: two paths of one call.
            await AnsweredAsync(HttpMethod.Put, $"{Registry}/config/orders-value", new { level = "FULL" });
            Assert.Equal("FULL", (await AnsweredAsync(HttpMethod.Get, $"{Registry}/config/orders-value")).GetProperty("level").GetString());
            await AnsweredAsync(HttpMethod.Put, $"{Registry}/config", new { level = "FORWARD" });
            Assert.Equal("FORWARD", (await AnsweredAsync(HttpMethod.Get, $"{Registry}/config")).GetProperty("level").GetString());

            var version = await AnsweredAsync(HttpMethod.Delete, $"{Registry}/subjects/orders-value/versions/1");
            Assert.Equal(1, version.GetProperty("version").GetInt32());
            await AnsweredAsync(HttpMethod.Delete, $"{Registry}/subjects/orders-value");

            // The server streams: each message is a line of the answer, which is read while the call goes on.
            Assert.True((await FirstOfStreamAsync(http, "/v3/health/watch?interval_seconds=1", broker, ct)).TryGetProperty("brokerCount", out _));

            await AnsweredAsync(HttpMethod.Post, "/v3/topics/orders/records",
                new { partition = 0, record = new { value = Convert.ToBase64String("first"u8) } });

            var consumed = await FirstOfStreamAsync(http, "/v3/topics/orders/partitions/0/records?offset=0&max_records=10", broker, ct);
            Assert.Equal(Convert.ToBase64String("first"u8),
                Assert.Single(consumed.GetProperty("records").EnumerateArray()).GetProperty("value").GetString());
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static void SecurityIsOff(JsonElement result) =>
        Assert.Equal("SECURITY_DISABLED", result.GetProperty("status").GetProperty("errorCode").GetString());

    // The first message of a server stream; the call is given up once it is read.
    private static async Task<JsonElement> FirstOfStreamAsync(HttpClient http, string path, BrokerProcess broker, CancellationToken ct)
    {
        using var answer = await http.GetAsync(path, HttpCompletionOption.ResponseHeadersRead, ct);
        Assert.True(answer.IsSuccessStatusCode, $"GET {path} answered {(int)answer.StatusCode}\n{broker.Dump()}");

        await using var stream = await answer.Content.ReadAsStreamAsync(ct);
        using var reader = new StreamReader(stream);
        var line = await reader.ReadLineAsync(ct);
        Assert.False(string.IsNullOrEmpty(line), $"GET {path} ended without a message\n{broker.Dump()}");

        using var json = JsonDocument.Parse(line);
        return json.RootElement.Clone();
    }
}
