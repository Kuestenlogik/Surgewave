using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The shipped broker's REST produce (<c>/admin/messages</c>) refuses a record without a key for a compacted topic
/// (#329), as the Kafka produce path does (#323): 400, and nothing of the request is appended.
/// </summary>
[Trait("Category", "Integration")]
public sealed class KeylessRecordOnCompactedTopicRestTests
{
    [Fact(Timeout = 180_000)]
    public async Task ARecordWithoutAKeyIsRefusedAloneAndInABatch()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        var topic = $"latest-by-key-{Guid.NewGuid():N}";
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct);
            using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build())
            {
                await admin.CreateTopicsAsync([new TopicSpecification
                {
                    Name = topic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string> { ["cleanup.policy"] = "compact" },
                }]);
            }

            using var client = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };

            using var alone = await client.PostAsJsonAsync($"/admin/messages/{topic}", new { value = "v" }, ct);
            Assert.True(alone.StatusCode == HttpStatusCode.BadRequest,
                $"a record without a key was answered {(int)alone.StatusCode}\n{broker.Dump()}");
            Assert.Contains("Compacted topic cannot accept message without key", await alone.Content.ReadAsStringAsync(ct), StringComparison.Ordinal);

            // The first of the two has a key, and is not appended either.
            using var batch = await client.PostAsJsonAsync(
                $"/admin/messages/{topic}/batch", new object[] { new { key = "a", value = "v" }, new { value = "v" } }, ct);
            Assert.True(batch.StatusCode == HttpStatusCode.BadRequest,
                $"a batch with a record without a key was answered {(int)batch.StatusCode}\n{broker.Dump()}");

            // Nothing was appended by either: the first record with a key is the topic's first.
            using var keyed = await client.PostAsJsonAsync($"/admin/messages/{topic}", new { key = "a", value = "v" }, ct);
            Assert.True(keyed.IsSuccessStatusCode, $"a record with a key was answered {(int)keyed.StatusCode}\n{broker.Dump()}");
            using var result = JsonDocument.Parse(await keyed.Content.ReadAsStringAsync(ct));
            Assert.Equal(0, result.RootElement.GetProperty("offset").GetInt64());
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }
}
