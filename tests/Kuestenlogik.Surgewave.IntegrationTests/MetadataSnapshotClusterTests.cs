using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using SurgewaveTopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// A broker that was down while the others cut the metadata log is brought back by their snapshot (#354): over the wire,
/// with its data on its disk, and as a replica that counts.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class MetadataSnapshotClusterTests(ITestOutputHelper output) : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "surgewave-snapshot-cluster-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact(Timeout = 240_000)]
    public async Task ABrokerThatWasDownForLongerThanTheLogReachesBackComesBackByTheSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output, configure: (builder, id) => builder
            .WithDataDirectory(Path.Combine(_root, $"broker-{id}"))
            .WithStorage(() => FileLogSegmentFactory.Create(useMmap: false))
            .WithRaftSnapshots(entries: 20, retainedEntries: 5));
        var away = cluster.Brokers.First(b => !b.IsController);
        var bootstrap = string.Join(",", cluster.Brokers.Where(b => b != away).Select(b => b.BootstrapServers));
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All }).Build();

        await admin.CreateTopicsAsync([Topic("kept"), Topic("gone")]);
        await producer.ProduceAsync("kept", new Message<Null, string> { Value = "before" }, ct);
        // A producer of its own, closed before the topic is deleted: one that knows a topic asks for it again when it is
        // gone, and the broker makes it anew for a producer that asks.
        using (var other = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All }).Build())
            await other.ProduceAsync("gone", new Message<Null, string> { Value = "before" }, ct);
        Assert.True(await cluster.Brokers.WaitForAsync(() => InSync(cluster, "kept") == 3 && away.LogManager.GetTopicPartitions("gone").Count == 1, Bound));

        await cluster.StopAsync(away);
        var knew = LogEndOf(away);
        await admin.DeleteTopicsAsync(["gone"]);
        for (var i = 0; i < 15; i++)
            await admin.CreateTopicsAsync([Topic($"new-{i}")]);
        for (var i = 0; i < 15; i += 2)
            await admin.DeleteTopicsAsync([$"new-{i}"]);
        await producer.ProduceAsync("kept", new Message<Null, string> { Value = "meanwhile" }, ct);
        Assert.True(
            await cluster.Brokers.WaitForAsync(() => cluster.Running.All(b => b.RaftNode!.LogStartIndex > knew + 1), Bound),
            $"the log still reaches back to {knew}: " + string.Join(", ", cluster.Running.Select(b => $"{b.BrokerId} starts at {b.RaftNode!.LogStartIndex}")));

        var back = await cluster.StartAgainAsync(away, ct);

        Assert.Equal(
            cluster.Running.First(b => b != back).ClusterState!.Topics.Keys.Order(),
            back.ClusterState!.Topics.Keys.Order());
        Assert.Null(back.ClusterState.GetTopic("gone"));
        Assert.True(await cluster.Brokers.WaitForAsync(() => InSync(cluster, "kept") == 3 && InSync(cluster, "new-1") == 3, Bound));
        Assert.False(Directory.Exists(Path.Combine(_root, $"broker-{back.BrokerId}", "gone")));

        // It counts: with another broker gone it is what makes the majority, of the log and of a topic.
        await cluster.StopAsync(cluster.Running.First(b => b != back && !b.IsController));
        await admin.CreateTopicsAsync([Topic("last", replicas: 2)]);
        using var consumer = new ConsumerBuilder<Null, string>(new ConsumerConfig { BootstrapServers = back.BootstrapServers, GroupId = "g" }).Build();
        consumer.Assign(new TopicPartitionOffset("kept", 0, Offset.Beginning));
        Assert.Equal("before", consumer.Consume(Bound)?.Message.Value);
        Assert.Equal("meanwhile", consumer.Consume(Bound)?.Message.Value);

        static TopicSpecification Topic(string name, short replicas = 3) => new() { Name = name, NumPartitions = 1, ReplicationFactor = replicas };
    }

    private static long LogEndOf(SurgewaveRuntime broker) => broker.RaftNode!.CommitIndex;

    private static int InSync(CoordinatorCluster cluster, string topic) =>
        cluster.Running.Min(b => b.ClusterState!.GetIsrSnapshot(new SurgewaveTopicPartition { Topic = topic, Partition = 0 }).Count);
}
