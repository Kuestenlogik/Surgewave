using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit;

using static Kuestenlogik.Surgewave.Broker.BootTests.KafkaWire;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A broker the controller no longer hears from is fenced, and every broker of the cluster says so (#325). Metadata
/// does not name it, and a new topic's replicas are placed on the brokers left (#326).
/// </summary>
/// <remarks>
/// The shipped broker never let a broker's session run out: the embedded runtime started the sweeper that asks
/// whether a broker has gone silent, the host of the shipped binary did not. A broker that crashed stayed unfenced
/// for good, and since the fence state is in the metadata log (#320) every broker reported it so. Three brokers of
/// the shipped binary; one that is not the controller is killed — none of its stop runs, so nothing tells the
/// cluster — and the two that are left have to name it fenced.
/// </remarks>
[Trait("Category", "Integration")]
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

                // Nor does Metadata name it (#326), which is where a client takes the brokers to connect to from.
                using var client = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
                var named = client.GetMetadata(TimeSpan.FromSeconds(30)).Brokers.Select(b => b.BrokerId).Order().ToArray();
                Assert.True(
                    named.SequenceEqual(new[] { 1, 2, 3 }.Where(id => id != killed)),
                    $"Metadata of a broker left names [{string.Join(",", named)}] after broker {killed} was killed\n{broker.Dump()}");
            }

            // A topic created now is placed on the two that are left (#326): every registered broker was taken
            // alike, and a third of its partitions was led by the broker that had gone.
            var asked = brokers.First(b => b != brokers[killed - 1]);
            var topic = $"placed-after-the-fence-{Guid.NewGuid():N}";
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = asked.BootstrapServers }).Build();
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 6, ReplicationFactor = 2 }]);
            await asked.WaitForLineAsync($"Topic {topic} created with", ct);

            var partitions = admin.GetMetadata(topic, TimeSpan.FromSeconds(30)).Topics.Single().Partitions;
            Assert.Equal(6, partitions.Count);
            Assert.All(partitions, partition => Assert.True(
                partition.Replicas.Length == 2 && !partition.Replicas.Contains(killed) && partition.Leader != killed,
                $"{topic}-{partition.PartitionId} has replicas [{string.Join(",", partition.Replicas)}] and leader {partition.Leader} "
                + $"after broker {killed} was fenced\n{asked.Dump()}"));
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
