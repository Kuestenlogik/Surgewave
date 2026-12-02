using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The quorum of the metadata log is described and its voters are changed over the broker's REST interface and with
/// the CLI (#343): the gRPC calls DescribeQuorum, AddRaftVoter and RemoveRaftVoter in their transcoded form, which
/// <c>surgewave cluster raft</c> and <c>cluster status</c> sit on.
/// </summary>
/// <remarks>
/// Three brokers of the shipped binary, all three voters. Every request goes to a broker that does not lead the
/// log, which hands it to the one that does.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class QuorumOverRestAndCliTests
{
    private const string ZeroDirectory = "00000000-0000-0000-0000-000000000000";

    [Fact(Timeout = 300_000)]
    public async Task AVoterIsRemovedAndAddedAgainOverRestAndWithTheCli()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 3).Select(_ => NewDataDir()).ToArray();
        var ports = Enumerable.Range(0, 3).Select(_ => BrokerPorts.Reserve()).ToArray();
        var nodes = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        var brokers = new List<BrokerProcess>();

        try
        {
            var starting = Enumerable.Range(0, 3).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}")).ToArray();
            foreach (var start in starting)
                brokers.Add(await start);

            using var http = new HttpClient();
            Uri At(int broker, string path) => new($"http://127.0.0.1:{brokers[broker - 1].RestPort}{path}");

            // Every broker gives the leader's description: the same leader, the three voters, nobody else.
            var described = new List<JsonDocument>();
            foreach (var broker in new[] { 1, 2, 3 })
                described.Add(await DescribedAsync(http, At(broker, "/v3/quorum"), ct));
            var leader = described[0].RootElement.GetProperty("leaderId").GetInt32();
            Assert.All(described, quorum =>
            {
                Assert.Equal(leader, quorum.RootElement.GetProperty("leaderId").GetInt32());
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                Assert.Empty(Nodes(quorum, "observers"));
            });

            // The one that is removed and the one that is asked are the two that do not lead.
            var removed = new[] { 1, 2, 3 }.First(id => id != leader);
            var asked = new[] { 1, 2, 3 }.First(id => id != leader && id != removed);
            var kept = new[] { 1, 2, 3 }.Where(id => id != removed).ToArray();

            using (var answer = await http.DeleteAsync(At(asked, $"/v3/quorum/voters/{removed}"), ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var quorum = await DescribedAsync(http, At(asked, "/v3/quorum"), ct))
            {
                Assert.Equal(kept, Nodes(quorum, "voters"));
                Assert.Equal([removed], Nodes(quorum, "observers"));
            }

            // Added again with no endpoint named: it is the one the cluster replicates to the broker over.
            using (var answer = await http.PostAsJsonAsync(At(asked, "/v3/quorum/voters"), new { nodeId = removed }, ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var quorum = await DescribedAsync(http, At(asked, "/v3/quorum"), ct))
            {
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                var added = quorum.RootElement.GetProperty("voters").EnumerateArray().Single(v => NodeOf(v) == removed);
                Assert.Equal(ZeroDirectory, added.GetProperty("directoryId").GetString());
                var listener = Assert.Single(added.GetProperty("listeners").EnumerateArray().ToList());
                Assert.Equal("127.0.0.1", listener.GetProperty("host").GetString());
                Assert.Equal(ports[removed - 1].Replication, listener.GetProperty("port").GetInt32());
            }

            // What does not fit is answered with Kafka's reasons.
            using (var answer = await http.PostAsJsonAsync(At(asked, "/v3/quorum/voters"), new { nodeId = removed }, ct))
                Assert.Equal("DUPLICATE_VOTER", await ErrorOfAsync(answer, ct));
            using (var answer = await http.DeleteAsync(At(asked, "/v3/quorum/voters/9"), ct))
                Assert.Equal("VOTER_NOT_FOUND", await ErrorOfAsync(answer, ct));
            using (var answer = await http.PostAsJsonAsync(At(asked, "/v3/quorum/voters"), new { nodeId = 9 }, ct))
                Assert.Equal("INVALID_REQUEST", await ErrorOfAsync(answer, ct));
            using (var answer = await http.DeleteAsync(
                At(asked, $"/v3/quorum/voters/{removed}?directory_id=0f8fad5b-d9cb-469f-a165-70867728950e"), ct))
            {
                // The voter was added with no directory id, which a request that names one does not contradict.
                Assert.Null(await ErrorOfAsync(answer, ct));
            }

            // The CLI, at the broker that was asked: the voter that the last request removed is an observer.
            string[] Cli(params string[] args) =>
            [
                "--bootstrap-server", brokers[asked - 1].BootstrapServers,
                "--broker-url", $"http://127.0.0.1:{brokers[asked - 1].RestPort}",
                "--format", "plain",
                .. args,
            ];

            var raft = await SurgewaveCli.RunAsync(ct, Cli("cluster", "raft"));
            Assert.True(raft.ExitCode == 0, raft.Output);
            Assert.Contains($"quorum\tleader={leader}", raft.Output, StringComparison.Ordinal);
            Assert.All(kept, id => Assert.Contains($"voter\t{id}\t", raft.Output, StringComparison.Ordinal));
            Assert.Contains($"observer\t{removed}\t", raft.Output, StringComparison.Ordinal);

            var add = await SurgewaveCli.RunAsync(ct, Cli("cluster", "raft", "add-voter", Text(removed)));
            Assert.True(add.ExitCode == 0, add.Output);
            Assert.Contains($"added\t{removed}", add.Output, StringComparison.Ordinal);

            var again = await SurgewaveCli.RunAsync(ct, Cli("cluster", "raft", "add-voter", Text(removed)));
            Assert.Equal(1, again.ExitCode);
            Assert.Contains("DUPLICATE_VOTER", again.Output, StringComparison.Ordinal);

            var status = await SurgewaveCli.RunAsync(ct, Cli("cluster", "status"));
            Assert.True(status.ExitCode == 0, status.Output);
            Assert.All(new[] { 1, 2, 3 }, id => Assert.Contains($"voter\t{id}\t", status.Output, StringComparison.Ordinal));
            Assert.DoesNotContain("observer\t", status.Output, StringComparison.Ordinal);

            var remove = await SurgewaveCli.RunAsync(ct, Cli("--yes", "cluster", "raft", "remove-voter", Text(removed)));
            Assert.True(remove.ExitCode == 0, remove.Output);
            Assert.Contains($"removed\t{removed}", remove.Output, StringComparison.Ordinal);
            using (var quorum = await DescribedAsync(http, At(asked, "/v3/quorum"), ct))
                Assert.Equal(kept, Nodes(quorum, "voters"));
        }
        catch (Exception ex) when (ex is not OperationCanceledException && brokers.Count > 0)
        {
            throw new Xunit.Sdk.XunitException(ex + Environment.NewLine + string.Join(Environment.NewLine, brokers.Select(b => b.Dump())));
        }
        finally
        {
            foreach (var broker in brokers)
                await broker.DisposeAsync();
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static string Text(int id) => id.ToString(CultureInfo.InvariantCulture);

    // The quorum as the broker at <paramref name="uri"/> gives it, which is the leader's.
    private static async Task<JsonDocument> DescribedAsync(HttpClient http, Uri uri, CancellationToken ct)
    {
        using var answer = await http.GetAsync(uri, ct);
        var body = await answer.Content.ReadAsStringAsync(ct);
        Assert.True(answer.IsSuccessStatusCode, $"GET {uri} answered {(int)answer.StatusCode}: {body}");
        var quorum = JsonDocument.Parse(body);
        Assert.True(ErrorOf(quorum.RootElement) is null, $"GET {uri}: {body}");
        return quorum;
    }

    private static async Task<string?> ErrorOfAsync(HttpResponseMessage answer, CancellationToken ct)
    {
        var body = await answer.Content.ReadAsStringAsync(ct);
        Assert.True(answer.IsSuccessStatusCode, $"{answer.RequestMessage?.Method} {answer.RequestMessage?.RequestUri} answered {(int)answer.StatusCode}: {body}");
        using var document = JsonDocument.Parse(body);
        return ErrorOf(document.RootElement);
    }

    // JSON of a proto message leaves out a field that has its default: no error code is no error.
    private static string? ErrorOf(JsonElement root) =>
        root.TryGetProperty("status", out var status) && status.TryGetProperty("errorCode", out var code) && code.GetString() != "NONE"
            ? code.GetString()
            : null;

    private static int[] Nodes(JsonDocument quorum, string name) =>
        quorum.RootElement.TryGetProperty(name, out var replicas) ? [.. replicas.EnumerateArray().Select(NodeOf).Order()] : [];

    private static int NodeOf(JsonElement replica) => replica.TryGetProperty("nodeId", out var id) ? id.GetInt32() : 0;

    private static string NewDataDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }
}
