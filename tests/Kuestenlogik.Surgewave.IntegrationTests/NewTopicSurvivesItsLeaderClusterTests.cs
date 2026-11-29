using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// A topic survives the loss of a partition's leader from the moment it is created (#306).
/// </summary>
/// <remarks>
/// A new partition had its leader as its only in-sync replica until the others had been seen to fetch, and a leader
/// lost in that time left the partition without one until it was back (#253): the cluster had two live replicas
/// with logs as empty as the leader's and elected neither. The leader is stopped here without waiting for anything,
/// which is what the fixture's ordinary stop is careful not to do.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
[Collection(nameof(BrokerSpawningCollection))]
public sealed class NewTopicSurvivesItsLeaderClusterTests(ITestOutputHelper output) : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(120);

    private CoordinatorCluster _cluster = null!;

    public async ValueTask InitializeAsync() => _cluster = await CoordinatorCluster.StartAsync(output);

    public async ValueTask DisposeAsync() => await _cluster.DisposeAsync();

    [Fact(Timeout = 240_000)]
    public async Task TheLeaderOfAPartitionJustCreatedIsStopped_AndAnotherReplicaLeadsAndTakesAnAcksAllProduce()
    {
        var ct = TestContext.Current.CancellationToken;
        var topic = $"orders-{Guid.NewGuid():N}";
        var partition = new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = 0 };

        var controller = _cluster.Brokers.Single(b => b.IsController);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = controller.BootstrapServers }).Build())
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 3 }]);
        }

        // The controller has applied what it committed, so it names the leader at once.
        var leaderId = CoordinatorCluster.LeaderOf(controller, topic, 0);
        Assert.True(leaderId > 0, $"the controller names no leader for {topic}-0 after creating it");
        var leader = _cluster.Brokers.Single(b => b.BrokerId == leaderId);
        var survivor = _cluster.Brokers.First(b => b != leader);
        Assert.Equal(3, survivor.ClusterState!.GetIsrSnapshot(partition).Count);

        await _cluster.StopAtOnceAsync(leader);

        // The survivors notice the failure by its heartbeats, and the controller among them elects.
        while (true)
        {
            var changed = survivor.ClusterState!.PartitionsChanged;
            var now = CoordinatorCluster.LeaderOf(survivor, topic, 0);
            if (now > 0 && now != leaderId)
                break;
            await changed.WaitAsync(Bound, ct);
        }

        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig
        {
            BootstrapServers = survivor.BootstrapServers,
            Acks = Acks.All,
            MessageTimeoutMs = 60_000,
        }).Build();
        var delivered = await producer.ProduceAsync(topic, new Message<Null, string> { Value = "after the leader" }, ct);

        Assert.Equal(PersistenceStatus.Persisted, delivered.Status);
        output.WriteLine($"{topic}-0: leader {leaderId} stopped, led by {CoordinatorCluster.LeaderOf(survivor, topic, 0)}, produced at {delivered.Offset}");
    }
}
