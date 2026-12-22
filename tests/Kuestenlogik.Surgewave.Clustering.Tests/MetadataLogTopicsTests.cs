using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// Once a broker is in a cluster, every topic it creates goes through the controller into the metadata log (#214),
/// whatever the entry point, and the creation completes when the topic has reached this broker.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class MetadataLogTopicsTests : IDisposable
{
    private const int BrokerId = 1;
    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-topiccreator-" + Guid.NewGuid().ToString("N"));
    private readonly ClusterState _clusterState = new();
    private readonly LogManager _logManager;
    private readonly FakeController _controller = new();
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public MetadataLogTopicsTests()
    {
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        var topics = new MetadataLogTopics(_controller, _controller, _clusterState, _logManager, BrokerId);
        _logManager.RouteTopicCreation(topics);
        _logManager.RouteTopicConfigChanges(topics);
    }

    // A cluster with a controller that has this broker registered.
    private void JoinTheCluster()
    {
        _clusterState.AddBroker(new BrokerNode { BrokerId = BrokerId, Host = "localhost", Port = 9092 });
        _clusterState.ControllerId = 2;
    }

    [Fact]
    public async Task ACreationBeforeTheFirstElectionWaitsForTheControllerAndThisBrokersRegistration()
    {
        var creating = _logManager.CreateTopicAsync("orders", 1, 1, cancellationToken: _ct);

        // A broker that has just started (#235): no controller elected yet, then one that has not registered it.
        Assert.False(_controller.FirstAsk.Task.IsCompleted);
        _clusterState.ControllerId = 2;
        Assert.False(_controller.FirstAsk.Task.IsCompleted);
        _clusterState.AddBroker(new BrokerNode { BrokerId = BrokerId, Host = "localhost", Port = 9092 });

        await _controller.FirstAsk.Task.WaitAsync(TimeSpan.FromSeconds(10), _ct);
        Apply("orders", 1, replicas: [2]);
        Assert.Equal("orders", (await creating).Name);
    }


    public void Dispose()
    {
        JoinTheCluster();
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    [Fact]
    public async Task ATopicIsCreatedByTheControllerNotInTheLogManagerAlone()
    {
        JoinTheCluster();
        var creating = _logManager.CreateTopicAsync("orders", 1, 1, new() { ["retention.ms"] = "1000" }, _ct);

        var asked = Assert.Single(_controller.Asked);
        Assert.Equal(("orders", 1, (short)1, "1000"), (asked.Topic, asked.Partitions, asked.ReplicationFactor, asked.Config!["retention.ms"]));
        Assert.Null(_logManager.GetTopicMetadata("orders"));
        Assert.False(creating.IsCompleted);

        Apply("orders", 1, replicas: [BrokerId]);
        var topic = await creating;
        Assert.Equal("1000", topic.Config["retention.ms"]);
    }

    [Fact]
    public async Task ACreationCompletesOnceThisBrokersReplicasAreLocal()
    {
        JoinTheCluster();
        var creating = _logManager.CreateTopicAsync("orders", 2, 1, cancellationToken: _ct);

        // The metadata log has the topic, but this broker's replica is not in its log manager yet.
        _clusterState.AddTopic(Topic("orders", 2));
        _clusterState.AssignReplicas(Partition("orders", 0), [2]);
        _clusterState.AssignReplicas(Partition("orders", 1), [BrokerId]);
        Assert.False(creating.IsCompleted);

        _logManager.EnsureTopicMetadata("orders", Guid.NewGuid(), 2, 1);
        Assert.Equal(2, (await creating).PartitionCount);
    }

    [Fact]
    public async Task ATopicOnlyOtherBrokersHostIsThereOnceItsPartitionsAreAssigned()
    {
        JoinTheCluster();
        var creating = _logManager.CreateTopicAsync("orders", 1, 1, cancellationToken: _ct);

        _clusterState.AddTopic(Topic("orders", 1));
        Assert.False(creating.IsCompleted);
        _clusterState.AssignReplicas(Partition("orders", 0), [2]);

        Assert.Equal("orders", (await creating).Name);
        Assert.Null(_logManager.GetTopicMetadata("orders"));
    }

    [Fact]
    public async Task ATopicTheMetadataLogHasExistsAlready()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [2]);

        var refused = await Assert.ThrowsAsync<TopicExistsException>(
            () => _logManager.CreateTopicAsync("orders", 1, cancellationToken: _ct));
        Assert.Contains("already exists", refused.Message, StringComparison.Ordinal);
        Assert.Empty(_controller.Asked);
    }

    [Fact]
    public async Task ATopicNoControllerTookIsRetriable()
    {
        JoinTheCluster();
        _controller.Takes = false;

        var refused = await Assert.ThrowsAsync<TopicNotCreatedException>(
            () => _logManager.CreateTopicAsync("orders", 1, cancellationToken: _ct));
        Assert.Equal("orders", refused.TopicName);
    }

    // #202 — a client's own placement goes to the controller as it is, its partition count and replication factor
    // taken from it.
    [Fact]
    public async Task AReplicaAssignmentOfRegisteredBrokersGoesToTheController()
    {
        JoinTheCluster();
        _clusterState.AddBroker(new BrokerNode { BrokerId = 2, Host = "localhost", Port = 9093 });

        var creating = _logManager.CreateTopicWithReplicaAssignmentAsync("orders", [[2, BrokerId], [BrokerId, 2]], cancellationToken: _ct);

        var asked = Assert.Single(_controller.Asked);
        Assert.Equal((2, (short)2), (asked.Partitions, asked.ReplicationFactor));
        Assert.Equal([[2, BrokerId], [BrokerId, 2]], asked.Replicas!.Select(r => r.ToArray()).ToArray());
        Apply("orders", 2, replicas: [2]);
        Assert.Equal("orders", (await creating).Name);
    }

    // #202 — a broker the cluster does not have is refused with Kafka's message, and the controller is not asked.
    [Fact]
    public async Task AReplicaAssignmentNamingAnUnregisteredBrokerIsRefused()
    {
        JoinTheCluster();

        var refused = await Assert.ThrowsAsync<InvalidReplicaAssignmentException>(
            () => _logManager.CreateTopicWithReplicaAssignmentAsync("orders", [[BrokerId], [7]], cancellationToken: _ct));

        Assert.Equal("The manual partition assignment includes broker 7, but no such broker is registered.", refused.Message);
        Assert.Empty(_controller.Asked);
    }

    // #334 — a partition none of whose replicas can lead it is refused with Kafka's message; one fenced replica
    // among them is not, and the controller starts the partition with another.
    [Fact]
    public async Task AReplicaAssignmentWhoseReplicasAreAllFencedIsRefused()
    {
        JoinTheCluster();
        _clusterState.AddBroker(new BrokerNode { BrokerId = 2, Host = "localhost", Port = 9093 });
        _clusterState.AddBroker(new BrokerNode { BrokerId = 3, Host = "localhost", Port = 9094 });
        var topics = new MetadataLogTopics(_controller, _controller, _clusterState, _logManager, BrokerId, isFenced: id => id != BrokerId);

        var refused = await Assert.ThrowsAsync<InvalidReplicaAssignmentException>(
            () => topics.CreateTopicAsync("orders", 2, 2, config: null, [[BrokerId, 2], [2, 3]], _ct));

        Assert.Equal(
            "All brokers specified in the manual partition assignment for partition 1 are fenced or in controlled shutdown.",
            refused.Message);
        Assert.Empty(_controller.Asked);
    }

    [Fact]
    public async Task ATopicIsRefusedAsKafkaRefusesItWhileEveryBrokerIsFenced()
    {
        // The controller placed nothing, and the client was told to try again (#336).
        JoinTheCluster();
        var topics = new MetadataLogTopics(_controller, _controller, _clusterState, _logManager, BrokerId, isFenced: _ => true);

        var refused = await Assert.ThrowsAsync<InvalidReplicationFactorException>(
            () => topics.CreateTopicAsync("orders", 1, 1, config: null, replicaAssignment: null, _ct));

        Assert.Equal(
            "Unable to replicate the partition 1 time(s): the target replication factor of 1 cannot be reached now. "
            + "All brokers are currently fenced.",
            refused.Message);
        Assert.Empty(_controller.Asked);
    }

    [Fact]
    public async Task ATopicWithMoreReplicasThanTheClusterHasBrokersIsRefused()
    {
        // The controller placed as many replicas as there were brokers and said nothing (#315).
        JoinTheCluster();
        _clusterState.AddBroker(new BrokerNode { BrokerId = 2, Host = "localhost", Port = 9093 });

        var refused = await Assert.ThrowsAsync<InvalidReplicationFactorException>(
            () => _logManager.CreateTopicAsync("orders", 1, replicationFactor: 3, cancellationToken: _ct)
                .WaitAsync(TimeSpan.FromSeconds(30), _ct));

        Assert.Equal(3, refused.ReplicationFactor);
        Assert.Equal(2, refused.Brokers);
        Assert.False(_controller.FirstAsk.Task.IsCompleted);
    }

    [Fact]
    public async Task MorePartitionsGoToTheControllerAndCompleteOnceThisBrokerKnowsThem()
    {
        // CreatePartitions added them to this broker's log manager alone (#321): no other broker learned of them,
        // and they had no replicas.
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);

        var growing = _logManager.AddPartitionsAsync("orders", 3, cancellationToken: _ct);
        await _controller.FirstGrowth.Task.WaitAsync(TimeSpan.FromSeconds(10), _ct);
        Assert.Equal(("orders", 3, null), _controller.Grown.Single());
        Assert.False(growing.IsCompleted);
        Assert.Equal(1, _logManager.GetTopicMetadata("orders")!.PartitionCount);

        // The metadata log brings the assignments and the count; this broker hosts a replica of each new partition.
        _clusterState.AssignReplicas(Partition("orders", 1), [BrokerId]);
        _clusterState.AssignReplicas(Partition("orders", 2), [BrokerId]);
        _clusterState.ExtendTopic("orders", 3);
        Assert.False(growing.IsCompleted);
        _logManager.EnsureTopicMetadata("orders", _clusterState.GetTopic("orders")!.TopicId, 3, 1);

        await growing.WaitAsync(TimeSpan.FromSeconds(10), _ct);
        Assert.Equal(3, _logManager.KnownTopic("orders")!.PartitionCount);
    }

    [Fact]
    public async Task MorePartitionsAreRefusedWhereTheTopicCannotBeGivenThem()
    {
        JoinTheCluster();
        _clusterState.AddBroker(new BrokerNode { BrokerId = 2, Host = "localhost", Port = 9093 });
        Apply("orders", 2, replicas: [BrokerId, 2]);

        // Unknown, and not an increase.
        await Assert.ThrowsAsync<InvalidPartitionsException>(() => _logManager.AddPartitionsAsync("nothing", 3, cancellationToken: _ct));
        await Assert.ThrowsAsync<InvalidPartitionsException>(() => _logManager.AddPartitionsAsync("orders", 2, cancellationToken: _ct));

        // A client's own placement: one entry for each new partition, each with partition 0's replication factor,
        // each of brokers the cluster has.
        await Assert.ThrowsAsync<InvalidReplicaAssignmentException>(
            () => _logManager.AddPartitionsAsync("orders", 4, [[BrokerId, 2]], _ct));
        await Assert.ThrowsAsync<InvalidReplicaAssignmentException>(
            () => _logManager.AddPartitionsAsync("orders", 3, [[BrokerId]], _ct));
        await Assert.ThrowsAsync<InvalidReplicaAssignmentException>(
            () => _logManager.AddPartitionsAsync("orders", 3, [[BrokerId, 9]], _ct));

        Assert.Empty(_controller.Grown);
    }

    [Fact]
    public async Task MorePartitionsNoControllerTookAreRetriable()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);
        _controller.Takes = false;

        await Assert.ThrowsAsync<TopicNotCreatedException>(() => _logManager.AddPartitionsAsync("orders", 2, cancellationToken: _ct));
    }

    [Fact]
    public async Task AConfigChangeGoesToTheControllerAndCompletesOnceThisBrokerHasIt()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);

        var changing = _logManager.UpdateTopicConfigAsync(
            "orders", new() { ["retention.ms"] = "5000", ["segment.bytes"] = "" }, cancellationToken: _ct);

        // Not changed here alone (#119): the controller has it, and this broker's copy waits for the metadata log.
        var changed = Assert.Single(_controller.Changed);
        Assert.Equal("5000", changed.Set["retention.ms"]);
        Assert.Equal(["segment.bytes"], changed.Removed);
        Assert.False(_logManager.GetTopicMetadata("orders")!.Config.ContainsKey("retention.ms"));
        Assert.False(changing.IsCompleted);

        _clusterState.ChangeTopicConfig("orders", changed.Set, changed.Removed);
        Assert.False(changing.IsCompleted);
        _logManager.ApplyTopicConfig("orders", _clusterState.GetTopic("orders")!.Config);

        Assert.True(await changing);
        Assert.Equal("5000", _logManager.GetTopicMetadata("orders")!.Config["retention.ms"]);
    }

    [Fact]
    public async Task AConfigChangeOfATopicTheMetadataLogDoesNotHaveIsRefused()
    {
        JoinTheCluster();
        Assert.False(await _logManager.UpdateTopicConfigAsync("unknown", new() { ["retention.ms"] = "5000" }, cancellationToken: _ct));
        Assert.Empty(_controller.Changed);
    }

    [Fact]
    public async Task AConfigChangeNoControllerTookIsRetriable()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);
        _controller.Takes = false;

        var refused = await Assert.ThrowsAsync<TopicConfigNotChangedException>(
            () => _logManager.UpdateTopicConfigAsync("orders", new() { ["retention.ms"] = "5000" }, cancellationToken: _ct));
        Assert.Equal("orders", refused.TopicName);
    }

    [Fact]
    public void TheMetadataLogsConfigReplacesWhatThisBrokerHad()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);
        _clusterState.ChangeTopicConfig("orders", new Dictionary<string, string> { ["retention.ms"] = "5000" }, []);

        Assert.True(_logManager.ApplyTopicConfig("orders", _clusterState.GetTopic("orders")!.Config));
        _clusterState.ChangeTopicConfig("orders", new Dictionary<string, string>(), ["retention.ms"]);
        Assert.True(_logManager.ApplyTopicConfig("orders", _clusterState.GetTopic("orders")!.Config));

        Assert.False(_logManager.GetTopicMetadata("orders")!.Config.ContainsKey("retention.ms"));
    }

    [Fact]
    public async Task ADeletionGoesToTheControllerAndCompletesOnceTheTopicIsGoneFromThisBroker()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);
        var id = _clusterState.GetTopic("orders")!.TopicId;

        var deleting = _logManager.DeleteTopicAsync("orders", _ct);

        // Not deleted here alone: the controller is asked, for the topic with this id.
        await _controller.FirstDeletion.Task.WaitAsync(_ct);
        Assert.Equal([("orders", id)], _controller.Deleted);
        Assert.NotNull(_logManager.GetTopicMetadata("orders"));

        _clusterState.RemoveTopic("orders");
        Assert.False(deleting.IsCompleted);
        Assert.True(await _logManager.DeleteLocalTopicAsync("orders", id, _ct));
        await deleting;
    }

    [Fact]
    public async Task ATopicThisBrokerHostsNoReplicaOfIsDeletedToo_AndAnUnknownOneIsNot()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [2]);

        var deleting = _logManager.DeleteTopicAsync("orders", _ct);
        await _controller.FirstDeletion.Task.WaitAsync(_ct);
        _clusterState.RemoveTopic("orders");
        await deleting;

        await Assert.ThrowsAsync<UnknownTopicException>(() => _logManager.DeleteTopicAsync("orders", _ct));
        Assert.Single(_controller.Deleted);
    }

    [Fact]
    public async Task ADeletionNoControllerTookIsRetriable()
    {
        JoinTheCluster();
        Apply("orders", 1, replicas: [BrokerId]);
        _controller.Takes = false;

        await Assert.ThrowsAsync<TopicNotDeletedException>(() => _logManager.DeleteTopicAsync("orders", _ct));
        Assert.NotNull(_logManager.GetTopicMetadata("orders"));
    }

    // The metadata log's TopicCreated, as this broker applies it.
    private void Apply(string topic, int partitions, List<int> replicas)
    {
        _clusterState.AddTopic(Topic(topic, partitions));
        for (var p = 0; p < partitions; p++)
            _clusterState.AssignReplicas(Partition(topic, p), replicas);
        if (replicas.Contains(BrokerId))
            _logManager.EnsureTopicMetadata(topic, _clusterState.GetTopic(topic)!.TopicId, partitions, 1, _clusterState.GetTopic(topic)!.Config);
    }

    private TopicMetadata Topic(string name, int partitions) => new()
    {
        Name = name,
        TopicId = Guid.NewGuid(),
        PartitionCount = partitions,
        ReplicationFactor = 1,
        Config = _controller.Asked.LastOrDefault(a => a.Topic == name).Config ?? [],
        CreatedAt = DateTime.UtcNow,
    };

    private static TopicPartition Partition(string topic, int partition) => new() { Topic = topic, Partition = partition };

    private sealed class FakeController : IClusterTopicCreator, IClusterTopicConfigWriter
    {
        public List<(string Topic, IReadOnlyDictionary<string, string> Set, IReadOnlyList<string> Removed)> Changed { get; } = [];

        public Task<bool> ChangeTopicConfigAsync(
            string topic, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed, CancellationToken ct)
        {
            Changed.Add((topic, set, removed));
            return Task.FromResult(Takes);
        }

        public List<(string Topic, int Partitions, short ReplicationFactor, Dictionary<string, string>? Config, IReadOnlyList<IReadOnlyList<int>>? Replicas)> Asked { get; } = [];

        public bool Takes { get; set; } = true;

        /// <summary>Completes at the first creation the controller is asked for.</summary>
        public TaskCompletionSource FirstAsk { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsController => true;

        public List<(string Topic, int TotalPartitions, IReadOnlyList<IReadOnlyList<int>>? ReplicaAssignment)> Grown { get; } = [];

        /// <summary>Completes at the first time the controller is asked for more partitions.</summary>
        public TaskCompletionSource FirstGrowth { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<(string Topic, Guid TopicId)> Deleted { get; } = [];

        /// <summary>Completes at the first deletion the controller is asked for.</summary>
        public TaskCompletionSource FirstDeletion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<bool> DeleteTopicAsync(string topic, Guid topicId, CancellationToken ct)
        {
            Deleted.Add((topic, topicId));
            FirstDeletion.TrySetResult();
            return Task.FromResult(Takes);
        }

        public Task<bool> AddPartitionsAsync(
            string topic, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
        {
            Grown.Add((topic, totalPartitions, replicaAssignment));
            FirstGrowth.TrySetResult();
            return Task.FromResult(Takes);
        }

        public Task<bool> CreateTopicAsync(
            string topic, int partitionCount, short replicationFactor, Dictionary<string, string>? config,
            IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
        {
            Asked.Add((topic, partitionCount, replicationFactor, config, replicaAssignment));
            FirstAsk.TrySetResult();
            return Task.FromResult(Takes);
        }
    }
}
