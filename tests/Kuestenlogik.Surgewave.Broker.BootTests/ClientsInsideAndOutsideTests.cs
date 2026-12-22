using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A client is told the brokers at the addresses of the listener it came in on (#273): two brokers with a listener for
/// the clients inside their network and one for those outside of it.
/// </summary>
/// <remarks>
/// The two sides differ in name and port here: <c>127.0.0.1</c> inside, <c>localhost</c> outside. A broker used to
/// advertise one name, and a client on the Docker host or outside a Kubernetes cluster was sent to in-cluster names.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class ClientsInsideAndOutsideTests
{
    [Fact(Timeout = 240_000)]
    public async Task EachSideIsToldItsOwnAddressesAndWorksOverThem()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = new[] { NewDataDir(), NewDataDir() };
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var outside = new[] { BrokerProcess.FreeTcpPort(), BrokerProcess.FreeTcpPort() };
        var nodes = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        var topic = $"orders-{Guid.NewGuid():N}";

        try
        {
            var starting = Enumerable.Range(0, 2).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}",
                "--Surgewave:Listeners:0:Name=EXTERNAL",
                $"--Surgewave:Listeners:0:Port={outside[i]}",
                "--Surgewave:Listeners:0:AdvertisedHost=localhost")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];

            var insideAddresses = ports.Select(p => $"127.0.0.1:{p.Kafka}").Order(StringComparer.Ordinal).ToArray();
            var outsideAddresses = outside.Select(p => $"localhost:{p}").Order(StringComparer.Ordinal).ToArray();

            using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = $"localhost:{outside[0]}" }).Build())
                await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 2, ReplicationFactor = 1 }]);

            // Kafka's Metadata, DescribeCluster and FindCoordinator, of either broker.
            foreach (var i in new[] { 0, 1 })
            {
                Assert.Equal(insideAddresses, await AddressesToldAsync($"127.0.0.1:{ports[i].Kafka}", topic));
                Assert.Equal(outsideAddresses, await AddressesToldAsync($"localhost:{outside[i]}", topic));
            }

            // The native protocol's.
            Assert.Equal(insideAddresses, await NativeAddressesToldAsync(ports[1].Kafka, ct));
            Assert.Equal(outsideAddresses, await NativeAddressesToldAsync(outside[1], ct));

            // And a client outside reaches the leader of each partition and its group's coordinator there.
            using (var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = $"localhost:{outside[0]}" }).Build())
            {
                foreach (var partition in new[] { 0, 1 })
                    await producer.ProduceAsync(new TopicPartition(topic, partition), new Message<Null, string> { Value = $"to-{partition}" }, ct);
            }
            using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
            {
                BootstrapServers = $"localhost:{outside[1]}",
                GroupId = "outside",
                AutoOffsetReset = AutoOffsetReset.Earliest,
            }).Build();
            consumer.Subscribe(topic);
            var read = new List<string>();
            while (read.Count < 2)
                read.Add(consumer.Consume(ct).Message.Value);
            Assert.Equal(["to-0", "to-1"], read.Order(StringComparer.Ordinal));
            consumer.Close();
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static async Task<string[]> AddressesToldAsync(string bootstrap, string topic)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        var fromMetadata = admin.GetMetadata(topic, TimeSpan.FromSeconds(30)).Brokers
            .Select(b => $"{b.Host}:{b.Port}").Order(StringComparer.Ordinal).ToArray();
        var described = await admin.DescribeClusterAsync(new DescribeClusterOptions { RequestTimeout = TimeSpan.FromSeconds(30) });
        Assert.Equal(fromMetadata, described.Nodes.Select(n => $"{n.Host}:{n.Port}").Order(StringComparer.Ordinal));
        return fromMetadata;
    }

    private static async Task<string[]> NativeAddressesToldAsync(int port, CancellationToken ct)
    {
        await using var client = new SurgewaveNativeClient("127.0.0.1", port);
        await client.ConnectAsync(ct);
        var info = await client.Cluster.GetClusterInfoAsync(ct);
        var listed = (await client.Cluster.ListBrokersAsync(ct)).Select(b => $"{b.Host}:{b.Port}").Order(StringComparer.Ordinal).ToArray();
        Assert.Contains($"{info.Host}:{info.Port}", listed);
        Assert.Equal(port, info.Port);
        return listed;
    }

    private static string NewDataDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }
}
