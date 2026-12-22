using System.Text;
using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The MCP server of the shipped broker (#355): it is there where it is enabled, its tools are answered by the broker,
/// and the quorum calls ask for the rights and are in the audit log as over REST (<see cref="QuorumRightsAndAuditTests"/>).
/// </summary>
[Trait("Category", "Integration")]
public sealed class McpServerOfTheBrokerTests
{
    [Fact(Timeout = 180_000)]
    public async Task AnAgentUsesTheBrokerWithTheRightsOfItsCaller()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);

        try
        {
            var acls = Path.Combine(dataDir, "acls.txt");
            await File.WriteAllTextAsync(acls, "User:anonymous|*|Cluster|Literal|kafka-cluster|Describe|Allow\n", ct);

            await using var broker = await BrokerProcess.StartAsync(dataDir, ct,
                "--Surgewave:Mcp:Enabled=true",
                "--Surgewave:Security:AclEnabled=true",
                $"--Surgewave:Security:AclFile={acls}",
                "--Surgewave:Audit:Enabled=true",
                "--Logging:LogLevel:Kuestenlogik.Surgewave.Broker.Audit.AuditLogger=Debug");
            var rest = new Uri($"http://127.0.0.1:{broker.RestPort}");
            await using var client = await McpClient.CreateAsync(
                new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri(rest, "/mcp") }), cancellationToken: ct);

            var quorum = await CallAsync("cluster_describe_quorum", []);
            Assert.True(quorum.GetProperty("leaderId").GetInt32() >= 0, $"{quorum}\n{broker.Dump()}");

            var removal = await client.CallToolAsync(
                "cluster_remove_raft_voter", new Dictionary<string, object?> { ["nodeId"] = 7 }, cancellationToken: ct);
            Assert.True(removal.IsError);
            var status = removal.StructuredContent!.Value.GetProperty("status");
            Assert.Equal("ACL_DENIED", status.GetProperty("errorCode").GetString());
            Assert.Equal("User:anonymous has no ALTER right on the cluster.", status.GetProperty("errorMessage").GetString());

            await broker.WaitForLineAsync("Wrote 1 audit events", ct);
            using (var http = new HttpClient { BaseAddress = rest })
            using (var events = JsonDocument.Parse(await http.GetStringAsync("/admin/audit?type=VoterRemoved", ct)))
            {
                var recorded = Assert.Single(events.RootElement.GetProperty("events").EnumerateArray());
                Assert.Equal("User:anonymous", recorded.GetProperty("principal").GetString());
                Assert.Equal("127.0.0.1", recorded.GetProperty("clientAddress").GetString());
                Assert.Equal("7", recorded.GetProperty("details").GetProperty("nodeId").GetString());
            }

            // The way of a record: a topic, two records of one call, and the wait for them.
            await CallAsync("topic_create_topic", new() { ["topic"] = "orders", ["numPartitions"] = 1, ["replicationFactor"] = 1 });
            var written = await CallAsync("producer_produce_batch", new()
            {
                ["messages"] = new[] { Message("first"), Message("second") },
            });
            Assert.Equal(2, written.GetProperty("successfulRecords").GetInt32());

            var read = await CallAsync("consumer_consume", new() { ["topic"] = "orders", ["pageSize"] = 1, ["waitMs"] = 30_000 });
            var records = Assert.Single(read.GetProperty("messages").EnumerateArray()).GetProperty("records");
            Assert.Equal("first", Encoding.UTF8.GetString(records[0].GetProperty("value").GetBytesFromBase64()));

            // Nothing after them: the tool comes back all the same.
            var none = await CallAsync("consumer_consume", new() { ["topic"] = "orders", ["offset"] = 2, ["waitMs"] = 500 });
            Assert.Empty(none.GetProperty("messages").EnumerateArray());

            async Task<JsonElement> CallAsync(string tool, Dictionary<string, object?> arguments)
            {
                var answer = await client.CallToolAsync(tool, arguments, cancellationToken: ct);
                Assert.True(answer.IsError != true,
                    $"{tool}: {(answer.Content.FirstOrDefault() as TextContentBlock)?.Text}\n{broker.Dump()}");
                return answer.StructuredContent!.Value;
            }
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static object Message(string value) =>
        new { topic = "orders", record = new { value = Convert.ToBase64String(Encoding.UTF8.GetBytes(value)) } };
}
