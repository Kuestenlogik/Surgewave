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
    private const string OtherDirectory = "0f8fad5b-d9cb-469f-a165-70867728950e";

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

            // Every broker gives a leader's description: the three voters, nobody else. Which leader is not held:
            // the three are asked at three moments, and the office may change hands between them.
            var described = new List<JsonDocument>();
            foreach (var broker in new[] { 1, 2, 3 })
                described.Add(await DescribedAsync(http, At(broker, "/v3/quorum"), ct));
            var leader = described[^1].RootElement.GetProperty("leaderId").GetInt32();
            Assert.All(described, quorum =>
            {
                Assert.Contains(quorum.RootElement.GetProperty("leaderId").GetInt32(), new[] { 1, 2, 3 });
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                Assert.Empty(Nodes(quorum, "observers"));
            });

            // The one that is removed and the one that is asked are the two that did not lead a moment ago.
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

            // Added again with no endpoint and no directory named: the endpoint is the one the cluster replicates
            // to the broker over, the directory the one the broker registered with (#347), which is its log
            // directory's.
            using (var answer = await http.PostAsJsonAsync(At(asked, "/v3/quorum/voters"), new { nodeId = removed }, ct))
                Assert.Null(await ErrorOfAsync(answer, ct));

            // All of the description is the leader's, the directory and the endpoints of the voter as well: the
            // broker that is asked may hold the entry of the addition a moment after the leader has committed it.
            using (var quorum = await DescribedAsync(http, At(asked, "/v3/quorum"), ct))
            {
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                var added = quorum.RootElement.GetProperty("voters").EnumerateArray().Single(v => NodeOf(v) == removed);
                Assert.Equal(DirectoryOf(dirs[removed - 1]), added.GetProperty("directoryId").GetString());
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
            // A removal that names a directory is held against the voter's: another one is another voter, which is
            // not there. That goes for a voter of the configuration as well, by the directory it registered with.
            using (var answer = await http.DeleteAsync(At(asked, $"/v3/quorum/voters/{removed}?directory_id={OtherDirectory}"), ct))
                Assert.Equal("VOTER_NOT_FOUND", await ErrorOfAsync(answer, ct));
            using (var answer = await http.DeleteAsync(At(asked, $"/v3/quorum/voters/{asked}?directory_id={OtherDirectory}"), ct))
                Assert.Equal("VOTER_NOT_FOUND", await ErrorOfAsync(answer, ct));
            using (var answer = await http.DeleteAsync(
                At(asked, $"/v3/quorum/voters/{removed}?directory_id={DirectoryOf(dirs[removed - 1])}"), ct))
            {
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
            Assert.Contains("quorum\tleader=", raft.Output, StringComparison.Ordinal);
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

    /// <summary>
    /// A broker that was never a voter is added (#347). It starts as a node that waits to be added — with the
    /// controller role and <c>ControllerQuorumVoters</c> naming the three voters there are, not itself — follows the
    /// log as an observer, and is added with the CLI at its own REST interface. Restarted with the same settings it
    /// goes by the voters of its log, which name it.
    /// </summary>
    [Fact(Timeout = 300_000)]
    public async Task ABrokerThatWasNeverAVoterIsAddedAndGoesByItsLogAfterARestart()
    {
        const string FourVoters = "The voters of the metadata log are 1, 2, 3, 4";
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 4).Select(_ => NewDataDir()).ToArray();
        var ports = Enumerable.Range(0, 4).Select(_ => BrokerPorts.Reserve()).ToArray();
        string NodesUpTo(int count) =>
            string.Join(",", Enumerable.Range(0, count).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        string[] ArgsOf(int broker) =>
        [
            $"--Surgewave:BrokerId={broker}",
            $"--Surgewave:ClusterNodes={NodesUpTo(broker == 4 ? 4 : 3)}",
            $"--Surgewave:ControllerQuorumVoters={voters}",
        ];
        var brokers = new List<BrokerProcess>();

        try
        {
            var starting = new[] { 1, 2, 3 }.Select(id => BrokerProcess.StartAsync(dirs[id - 1], ports[id - 1], ct, ArgsOf(id))).ToArray();
            foreach (var start in starting)
                brokers.Add(await start);

            // The fourth joins the running cluster, which its settings do not make it a voter of.
            brokers.Add(await BrokerProcess.StartAsync(dirs[3], ports[3], ct, ArgsOf(4)));

            using var http = new HttpClient();
            Uri At(int broker, string path) => new($"http://127.0.0.1:{brokers[broker - 1].RestPort}{path}");
            using (var quorum = await DescribedAsync(http, At(4, "/v3/quorum"), ct))
            {
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                Assert.Equal([4], Nodes(quorum, "observers"));

                // Each is named with the directory its broker registered with: the voters of the configuration,
                // which the voter set names no directory for, and the observer.
                foreach (var replica in quorum.RootElement.GetProperty("voters").EnumerateArray()
                    .Concat(quorum.RootElement.GetProperty("observers").EnumerateArray()))
                {
                    Assert.Equal(DirectoryOf(dirs[NodeOf(replica) - 1]), replica.GetProperty("directoryId").GetString());
                }
            }

            var add = await SurgewaveCli.RunAsync(ct,
                "--bootstrap-server", brokers[3].BootstrapServers,
                "--broker-url", $"http://127.0.0.1:{brokers[3].RestPort}",
                "--format", "plain",
                "cluster", "raft", "add-voter", "4");
            Assert.True(add.ExitCode == 0, add.Output);
            Assert.Contains("added\t4", add.Output, StringComparison.Ordinal);

            foreach (var broker in new[] { 1, 2, 3, 4 })
            {
                using var quorum = await DescribedAsync(http, At(broker, "/v3/quorum"), ct);
                Assert.Equal([1, 2, 3, 4], Nodes(quorum, "voters"));
                Assert.Empty(Nodes(quorum, "observers"));
            }

            // The description is the leader's. The node's own word is in its log: it holds the entry that adds it,
            // and that names it with its directory, which the request did not.
            await brokers[3].WaitForLineAsync(FourVoters, ct);
            using (var quorum = await DescribedAsync(http, At(4, "/v3/quorum"), ct))
            {
                var added = quorum.RootElement.GetProperty("voters").EnumerateArray().Single(v => NodeOf(v) == 4);
                Assert.Equal(DirectoryOf(dirs[3]), added.GetProperty("directoryId").GetString());
                Assert.NotEmpty(added.GetProperty("listeners").EnumerateArray().ToList());
            }

            // Again, on what it wrote and with the settings it had, which name three voters.
            await brokers[3].StopAsync(ct);
            await brokers[3].DisposeAsync();
            brokers[3] = await BrokerProcess.StartAsync(dirs[3], ports[3], ct, ArgsOf(4));
            await brokers[3].WaitForLineAsync(FourVoters, ct);
            using (var quorum = await DescribedAsync(http, At(4, "/v3/quorum"), ct))
                Assert.Equal([1, 2, 3, 4], Nodes(quorum, "voters"));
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

    /// <summary>
    /// A voter keeps its entry of the voter set true (#347). The first change writes the voters of the configuration
    /// into the log without directory and endpoint; a voter that starts and finds its entry so tells the leader with
    /// an update of its own, and the description names it with both.
    /// </summary>
    [Fact(Timeout = 300_000)]
    public async Task AVoterThatStartsTellsTheLeaderItsDirectoryAndEndpoint()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 3).Select(_ => NewDataDir()).ToArray();
        var ports = Enumerable.Range(0, 3).Select(_ => BrokerPorts.Reserve()).ToArray();
        var nodes = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        string[] ArgsOf(int broker) =>
        [
            $"--Surgewave:BrokerId={broker}",
            $"--Surgewave:ClusterNodes={nodes}",
            $"--Surgewave:ControllerQuorumVoters={voters}",
        ];
        var brokers = new List<BrokerProcess>();

        try
        {
            var starting = new[] { 1, 2, 3 }.Select(id => BrokerProcess.StartAsync(dirs[id - 1], ports[id - 1], ct, ArgsOf(id))).ToArray();
            foreach (var start in starting)
                brokers.Add(await start);

            using var http = new HttpClient();
            Uri At(int broker, string path) => new($"http://127.0.0.1:{brokers[broker - 1].RestPort}{path}");
            JsonElement Voter(JsonDocument quorum, int id) =>
                quorum.RootElement.GetProperty("voters").EnumerateArray().Single(v => NodeOf(v) == id);

            // A change, so that the log has a voter set: one voter is removed and added again. The other two are in
            // it as the configuration had them.
            int leader;
            using (var quorum = await DescribedAsync(http, At(1, "/v3/quorum"), ct))
                leader = quorum.RootElement.GetProperty("leaderId").GetInt32();
            var others = new[] { 1, 2, 3 }.Where(id => id != leader).ToArray();
            var (changed, restarted) = (others[0], others[1]);
            using (var answer = await http.DeleteAsync(At(leader, $"/v3/quorum/voters/{changed}"), ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var answer = await http.PostAsJsonAsync(At(leader, "/v3/quorum/voters"), new { node_id = changed }, ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var quorum = await DescribedAsync(http, At(leader, "/v3/quorum"), ct))
                Assert.Empty(Voter(quorum, restarted).GetProperty("listeners").EnumerateArray());

            // It starts again, on what it wrote, finds its entry without directory and endpoint, and says so itself
            // once the leader has made the update.
            var index = restarted - 1;
            await brokers[index].StopAsync(ct);
            await brokers[index].DisposeAsync();
            brokers[index] = await BrokerProcess.StartAsync(dirs[index], ports[index], ct, ArgsOf(restarted));
            await brokers[index].WaitForLineAsync(
                $"Node {restarted} told the leader that it is a voter at 127.0.0.1:{ports[index].Replication} "
                + $"with directory {DirectoryOf(dirs[index])}: Done", ct);

            using (var quorum = await DescribedAsync(http, At(leader, "/v3/quorum"), ct))
            {
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                var entry = Voter(quorum, restarted);
                Assert.Equal(DirectoryOf(dirs[index]), entry.GetProperty("directoryId").GetString());
                var listener = Assert.Single(entry.GetProperty("listeners").EnumerateArray());
                Assert.Equal("REPLICATION", listener.GetProperty("name").GetString());
                Assert.Equal(ports[index].Replication, listener.GetProperty("port").GetInt32());
            }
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

    /// <summary>
    /// A voter starts again on another replication port (#356): the others name it at the old one, in their settings
    /// and in the voter set. It tells the leader where it is before it has the log, is sent the log there, and is
    /// named there; and a leader that starts again after that, whose settings still have the old port, reaches it.
    /// </summary>
    [Fact(Timeout = 300_000)]
    public async Task AVoterThatMovedIsReachedAtItsNewPort()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 3).Select(_ => NewDataDir()).ToArray();
        var ports = Enumerable.Range(0, 3).Select(_ => BrokerPorts.Reserve()).ToArray();
        var nodes = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        string[] ArgsOf(int broker) =>
        [
            $"--Surgewave:BrokerId={broker}",
            $"--Surgewave:ClusterNodes={nodes}",
            $"--Surgewave:ControllerQuorumVoters={voters}",
        ];
        var brokers = new List<BrokerProcess>();

        try
        {
            var starting = new[] { 1, 2, 3 }.Select(id => BrokerProcess.StartAsync(dirs[id - 1], ports[id - 1], ct, ArgsOf(id))).ToArray();
            foreach (var start in starting)
                brokers.Add(await start);

            using var http = new HttpClient();
            Uri At(int broker, string path) => new($"http://127.0.0.1:{brokers[broker - 1].RestPort}{path}");
            int PortOf(JsonDocument quorum, int id) => quorum.RootElement.GetProperty("voters").EnumerateArray()
                .Single(v => NodeOf(v) == id).GetProperty("listeners").EnumerateArray()
                .Single(l => l.GetProperty("name").GetString() == "REPLICATION").GetProperty("port").GetInt32();

            // Removed and added, so that the voter set names the port it is about to leave.
            int leader;
            using (var quorum = await DescribedAsync(http, At(1, "/v3/quorum"), ct))
                leader = quorum.RootElement.GetProperty("leaderId").GetInt32();
            var moved = new[] { 1, 2, 3 }.First(id => id != leader);
            using (var answer = await http.DeleteAsync(At(leader, $"/v3/quorum/voters/{moved}"), ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var answer = await http.PostAsJsonAsync(At(leader, "/v3/quorum/voters"), new { node_id = moved }, ct))
                Assert.Null(await ErrorOfAsync(answer, ct));
            using (var quorum = await DescribedAsync(http, At(leader, "/v3/quorum"), ct))
                Assert.Equal(ports[moved - 1].Replication, PortOf(quorum, moved));

            var place = ports[moved - 1] with { Replication = BrokerPorts.Reserve().Replication };
            await brokers[moved - 1].StopAsync(ct);
            await brokers[moved - 1].DisposeAsync();
            brokers[moved - 1] = await BrokerProcess.StartAsync(dirs[moved - 1], place, ct, ArgsOf(moved));
            await brokers[moved - 1].WaitForLineAsync(
                $"Node {moved} told the leader that it is a voter at 127.0.0.1:{place.Replication} "
                + $"with directory {DirectoryOf(dirs[moved - 1])}: Done", ct);
            using (var quorum = await DescribedAsync(http, At(moved, "/v3/quorum"), ct))
            {
                Assert.Equal([1, 2, 3], Nodes(quorum, "voters"));
                Assert.Equal(place.Replication, PortOf(quorum, moved));
            }

            // The third voter is down, so nothing is decided without the one that moved: a restarted broker is ready
            // only with a quorum, and finds it at the new port although its settings name the old one.
            var third = new[] { 1, 2, 3 }.First(id => id != leader && id != moved);
            await brokers[third - 1].StopAsync(ct);
            await brokers[leader - 1].StopAsync(ct);
            await brokers[leader - 1].DisposeAsync();
            brokers[leader - 1] = await BrokerProcess.StartAsync(dirs[leader - 1], ports[leader - 1], ct, ArgsOf(leader));
            using (var quorum = await DescribedAsync(http, At(leader, "/v3/quorum"), ct))
                Assert.Equal(place.Replication, PortOf(quorum, moved));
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

    // The id of the broker's log directory, as its meta.properties has it.
    private static string DirectoryOf(string dataDir)
    {
        var file = Directory.GetFiles(dataDir, "meta.properties", SearchOption.AllDirectories).OrderBy(f => f.Length).First();
        return File.ReadAllLines(file).Single(l => l.StartsWith("directory.id=", StringComparison.Ordinal))["directory.id=".Length..].Trim();
    }

    private static string NewDataDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }
}
