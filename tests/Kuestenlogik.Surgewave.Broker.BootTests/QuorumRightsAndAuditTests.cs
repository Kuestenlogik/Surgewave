using System.Net.Http.Json;
using System.Text.Json;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The rights to the quorum of the metadata log on the shipped broker (#347): with ACLs on, a caller that has
/// DESCRIBE on the cluster and not ALTER has the quorum described over REST and is refused a change of its voters,
/// and the refused change is in the audit log. What the rights are and that Kafka's requests ask for the same is in
/// <c>QuorumAccessTests</c>; that the host hands its authorizer and its audit log to the calls only it can show.
/// </summary>
[Trait("Category", "Integration")]
public sealed class QuorumRightsAndAuditTests
{
    [Fact(Timeout = 180_000)]
    public async Task AChangeWithoutTheRightIsRefusedAndRecorded()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);

        try
        {
            // The caller of this test is not authenticated: the anonymous principal, which may describe the cluster.
            var acls = Path.Combine(dataDir, "acls.txt");
            await File.WriteAllTextAsync(acls, "User:anonymous|*|Cluster|Literal|kafka-cluster|Describe|Allow\n", ct);

            await using var broker = await BrokerProcess.StartAsync(dataDir, ct,
                "--Surgewave:Security:AclEnabled=true",
                $"--Surgewave:Security:AclFile={acls}",
                "--Surgewave:Audit:Enabled=true",
                // The audit log says when it has written what it was handed, which is what the test waits for.
                "--Logging:LogLevel:Kuestenlogik.Surgewave.Broker.Audit.AuditLogger=Debug");
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };

            using (var described = await http.GetAsync("/v3/quorum", ct))
            {
                var quorum = await JsonAsync(described, broker, ct);
                Assert.True(quorum.GetProperty("leaderId").GetInt32() >= 0, $"GET /v3/quorum: {quorum}\n{broker.Dump()}");
            }

            using (var removal = await http.DeleteAsync("/v3/quorum/voters/7", ct))
            {
                var status = (await JsonAsync(removal, broker, ct)).GetProperty("status");
                Assert.Equal("ACL_DENIED", status.GetProperty("errorCode").GetString());
                Assert.Equal("User:anonymous has no ALTER right on the cluster.", status.GetProperty("errorMessage").GetString());
            }

            await broker.WaitForLineAsync("Wrote 1 audit events", ct);
            using var audited = await http.GetAsync("/admin/audit?type=VoterRemoved", ct);
            var recorded = Assert.Single((await JsonAsync(audited, broker, ct)).GetProperty("events").EnumerateArray());
            Assert.Equal("User:anonymous", recorded.GetProperty("principal").GetString());
            Assert.Equal("kafka-cluster", recorded.GetProperty("resourceName").GetString());
            Assert.False(recorded.GetProperty("success").GetBoolean());
            Assert.Equal("7", recorded.GetProperty("details").GetProperty("nodeId").GetString());
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static async Task<JsonElement> JsonAsync(HttpResponseMessage answer, BrokerProcess broker, CancellationToken ct)
    {
        var text = await answer.Content.ReadAsStringAsync(ct);
        Assert.True(answer.IsSuccessStatusCode,
            $"{answer.RequestMessage?.Method} {answer.RequestMessage?.RequestUri} answered {(int)answer.StatusCode}: {text}\n{broker.Dump()}");
        using var json = JsonDocument.Parse(text);
        return json.RootElement.Clone();
    }
}
