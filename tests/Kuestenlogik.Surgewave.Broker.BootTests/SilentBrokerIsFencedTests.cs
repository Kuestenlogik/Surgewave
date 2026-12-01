using Xunit;

using static Kuestenlogik.Surgewave.Broker.BootTests.KafkaWire;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A broker the controller no longer hears from is fenced, and every broker of the cluster says so (#325).
/// </summary>
/// <remarks>
/// The shipped broker never let a broker's session run out: the embedded runtime started the sweeper that asks
/// whether a broker has gone silent, the host of the shipped binary did not. A broker that crashed stayed unfenced
/// for good, and since the fence state is in the metadata log (#320) every broker reported it so. Three brokers of
/// the shipped binary; one that is not the controller is killed — none of its stop runs, so nothing tells the
/// cluster — and the two that are left have to name it fenced.
/// </remarks>
[Trait("Category", "Integration")]
[Collection("BrokerBoot")]
public sealed class SilentBrokerIsFencedTests
{
    // The shortest session the configuration takes with a heartbeat every second: the interval plus the time a
    // heartbeat's request is given.
    private const int SessionTimeoutMs = 11_000;

    [Fact(Timeout = 300_000)]
    public async Task TheBrokersLeftNameAKilledBrokerFenced_AndNoOther()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = new[] { NewDataDir(), NewDataDir(), NewDataDir() };
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));

        try
        {
            var starting = Enumerable.Range(0, 3).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}",
                "--Surgewave:HeartbeatIntervalMs=1000",
                $"--Surgewave:BrokerSessionTimeoutMs={SessionTimeoutMs}",
                "--Surgewave:BrokerMinFencedDwellMs=0")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];
            await using var third = await starting[2];
            var brokers = new[] { first, second, third };

            // Every broker has learned from the metadata log that all three are unfenced: each says so as it applies
            // the entry.
            foreach (var broker in brokers)
            {
                foreach (var id in new[] { 1, 2, 3 })
                    await broker.WaitForLineAsync(UnfencedLine(id), ct);
                Assert.Equal(
                    new SortedDictionary<int, bool> { [1] = false, [2] = false, [3] = false },
                    await DescribeClusterAsync(broker.KafkaPort, includeFenced: true, ct));
            }

            var controller = (await MetadataAsync(first.KafkaPort, "no-such-topic", ct)).ControllerId;
            Assert.InRange(controller, 1, 3);
            var killed = controller == 3 ? 2 : 3;
            await brokers[killed - 1].KillAsync(ct);

            foreach (var broker in brokers.Where(b => b != brokers[killed - 1]))
            {
                await broker.WaitForLineAsync(FencedLine(killed), ct);

                var all = await DescribeClusterAsync(broker.KafkaPort, includeFenced: true, ct);
                Assert.True(
                    all.Count == 3 && all.All(b => b.Value == (b.Key == killed)),
                    $"asked for the fenced brokers too, a broker left names {Describe(all)} after broker {killed} was killed\n{broker.Dump()}");

                // A client that does not ask for fenced brokers is not told of one, as Kafka's is not (KIP-1073).
                var unfenced = await DescribeClusterAsync(broker.KafkaPort, includeFenced: false, ct);
                Assert.Equal(new[] { 1, 2, 3 }.Where(id => id != killed), unfenced.Keys);
                Assert.All(unfenced.Values, Assert.False);
            }
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static string UnfencedLine(int brokerId) => $"Broker {brokerId} is unfenced, as the metadata log says";

    private static string FencedLine(int brokerId) => $"Broker {brokerId} is fenced, as the metadata log says";

    private static string Describe(SortedDictionary<int, bool> brokers)
        => string.Join(", ", brokers.Select(b => $"{b.Key} {(b.Value ? "fenced" : "unfenced")}"));

    private static string NewDataDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }
}
