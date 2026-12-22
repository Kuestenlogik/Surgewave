using System.Net;
using System.Net.Http.Json;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The embedded Connect workers of a cluster (#282): one broker runs the connectors and pipelines, every broker answers
/// for them, and another broker takes them over when that one is gone. Each broker ran a worker of its own before, and
/// only the one that happened to lead the stores' partitions had what was stored.
/// </summary>
[Trait("Category", "Integration")]
public sealed class EmbeddedConnectInAClusterTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(90);

    [Theory(Timeout = 300_000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EveryBrokerAnswersForThePipelinesAndAnotherTakesThemOver(bool killed)
    {
        const int size = 3;
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, size).Select(_ => Directory.CreateTempSubdirectory("surgewave-boottest-").FullName).ToArray();
        var ports = Enumerable.Range(0, size).Select(_ => BrokerPorts.Reserve()).ToArray();
        var nodes = string.Join(",", ports.Select((p, i) => $"{i + 1}:127.0.0.1:{p.Kafka}:{p.Replication}"));
        var voters = string.Join(",", ports.Select((p, i) => $"{i + 1}@127.0.0.1:{p.Replication}"));
        var brokers = new List<BrokerProcess>();
        using var http = new HttpClient();

        try
        {
            for (var i = 0; i < size; i++)
            {
                brokers.Add(BrokerProcess.Launch(dirs[i], ports[i],
                    $"--Surgewave:BrokerId={i + 1}",
                    $"--Surgewave:ClusterNodes={nodes}",
                    $"--Surgewave:ControllerQuorumVoters={voters}",
                    $"--Surgewave:DefaultReplicationFactor={size}",
                    "--Surgewave:MinInSyncReplicas=2",
                    "--Surgewave:Connect:Enabled=true"));
            }
            foreach (var broker in brokers)
                await broker.WaitUntilReadyAsync(ct);
            string Dump() => string.Join("\n", brokers.Select((b, i) => $"--- broker {i + 1} ---\n{b.Dump()}"));

            // Every broker answers, and one of them runs the worker.
            foreach (var broker in brokers)
                Assert.True(await ClientDrive.UntilAsync(async () => await PipelinesAsync(http, broker, ct) is not null, Bound, ct), Dump());
            var seat = Assert.Single(brokers, RunsConnect);
            var others = brokers.Where(b => b != seat).ToArray();

            // Created through one that does not run them, seen through all: over REST, and over gRPC.
            var name = $"orders-{Guid.NewGuid():N}";
            // Refused while a replica of the store is still behind: what is confirmed is on two brokers.
            Assert.True(await ClientDrive.UntilAsync(async () =>
            {
                using var created = await http.PostAsJsonAsync(new Uri($"http://127.0.0.1:{others[0].RestPort}/api/pipelines"), new { name }, ct);
                return created.StatusCode == HttpStatusCode.Created;
            }, Bound, ct), Dump());
            foreach (var broker in brokers)
            {
                Assert.Contains(name, await PipelinesAsync(http, broker, ct) ?? "", StringComparison.Ordinal);

                Assert.Equal("0", await GrpcStatusOfListConnectorsAsync(http, broker, ct));
            }

            if (killed)
                await seat.KillAsync(ct);
            else
                await seat.StopAsync(ct);

            // Another broker has them, and both that are left say so.
            foreach (var broker in others)
            {
                Assert.True(await ClientDrive.UntilAsync(
                    async () => (await PipelinesAsync(http, broker, ct))?.Contains(name, StringComparison.Ordinal) == true, Bound, ct), Dump());
            }
            Assert.Single(others, RunsConnect);
        }
        finally
        {
            foreach (var broker in brokers)
                await broker.DisposeAsync();
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static bool RunsConnect(BrokerProcess broker) => broker.Log.Contains(BrokerProcess.ConnectStartedLine, StringComparison.Ordinal);

    // An empty message over HTTP/2: what a gRPC client sends, and the status of the call is in the trailers.
    private static async Task<string?> GrpcStatusOfListConnectorsAsync(HttpClient http, BrokerProcess broker, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post,
            new Uri($"http://127.0.0.1:{broker.SecondEndpointPort}/klsurgewave.ConnectService/ListConnectors"))
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(new byte[5]) { Headers = { ContentType = new("application/grpc") } },
        };
        request.Headers.TE.ParseAdd("trailers");
        using var response = await http.SendAsync(request, ct);
        return response.TrailingHeaders.TryGetValues("grpc-status", out var status) ? status.Single() : $"none, HTTP {(int)response.StatusCode}";
    }

    // Null while the broker, or the one it asks, has no answer.
    private static async Task<string?> PipelinesAsync(HttpClient http, BrokerProcess broker, CancellationToken ct)
    {
        try
        {
            using var response = await http.GetAsync(new Uri($"http://127.0.0.1:{broker.RestPort}/api/pipelines"), ct);
            return response.IsSuccessStatusCode ? await response.Content.ReadAsStringAsync(ct) : null;
        }
        catch (HttpRequestException)
        {
            return null;
        }
    }
}
