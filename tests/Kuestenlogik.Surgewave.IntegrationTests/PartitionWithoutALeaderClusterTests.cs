using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using TopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// A cluster of brokers through the loss of a partition's last in-sync replica (#253, #298): every broker that is left
/// says that the partition has no leader, and the partition is led again, with its records, once that broker is back.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class PartitionWithoutALeaderClusterTests(ITestOutputHelper output) : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "surgewave-leaderless-it-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
    }

    [Fact(Timeout = 240_000)]
    public async Task EveryBrokerSaysThereIsNoLeaderUntilTheLastInSyncReplicaIsBack()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output, configure: (builder, id) => builder
            .WithDataDirectory(Path.Combine(_root, $"broker-{id}"))
            .WithStorageEngine(StorageEngines.File));
        var topic = $"alone-{Guid.NewGuid():N}";
        var tp = new TopicPartition { Topic = topic, Partition = 0 };

        // Three partitions with one replica each, one on each broker: the one of a broker that is not the controller is
        // the partition whose last in-sync replica is lost.
        await using (var client = await ConnectAsync(cluster.Brokers[0], ct))
            await client.Topics.CreateAsync(topic, 3, 1, cancellationToken: ct);
        await KnownAsync(cluster, () => Enumerable.Range(0, 3).All(p =>
            cluster.Brokers.TrueForAll(b => CoordinatorCluster.LeaderOf(b, topic, p) > 0)), "a leader for every partition", ct);
        var lost = cluster.Brokers.First(b => !b.IsController);
        tp = tp with { Partition = Enumerable.Range(0, 3).Single(p => CoordinatorCluster.LeaderOf(lost, topic, p) == lost.BrokerId) };
        await using (var client = await ConnectAsync(lost, ct))
            await client.Messaging.SendAsync(topic, tp.Partition, null, Encoding.UTF8.GetBytes("kept"), ct);

        await cluster.StopAtOnceAsync(lost);
        await KnownAsync(cluster, () => cluster.Running.All(b => CoordinatorCluster.LeaderOf(b, topic, tp.Partition) == -1),
            "that the partition has no leader", ct);

        foreach (var broker in cluster.Running)
        {
            Assert.Equal([lost.BrokerId], broker.ClusterState!.GetIsrSnapshot(tp));

            await using var client = await ConnectAsync(broker, ct);
            var described = (await client.Topics.DescribeAsync(topic, ct)).Partitions.Single(p => p.PartitionId == tp.Partition);
            Assert.Equal(-1, described.Leader);
            Assert.Equal([lost.BrokerId], described.Isr);

            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = $"127.0.0.1:{broker.Port}" }).Build();
            var metadata = admin.GetMetadata(topic, Bound).Topics.Single().Partitions.Single(p => p.PartitionId == tp.Partition);
            Assert.Equal(-1, metadata.Leader);
            Assert.Equal(ErrorCode.LeaderNotAvailable, metadata.Error.Code);
        }

        var back = await cluster.StartAgainAsync(lost, ct);
        await KnownAsync(cluster, () => cluster.Brokers.TrueForAll(b => CoordinatorCluster.LeaderOf(b, topic, tp.Partition) == back.BrokerId),
            "the leader that is back", ct);

        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = $"127.0.0.1:{cluster.Brokers.First(b => b != back).Port}",
            GroupId = topic,
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Assign(new Confluent.Kafka.TopicPartitionOffset(topic, tp.Partition, Offset.Beginning));
        Assert.Equal("kept", consumer.Consume(Bound)?.Message.Value);
    }

    private static async Task<SurgewaveNativeClient> ConnectAsync(SurgewaveRuntime broker, CancellationToken ct)
    {
        var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        return client;
    }

    private static async Task KnownAsync(CoordinatorCluster cluster, Func<bool> known, string what, CancellationToken ct)
        => Assert.True(await cluster.Running.ToList().WaitForAsync(known, Bound).WaitAsync(ct), $"not every broker came to know {what}");
}
