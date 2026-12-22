using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// What the controller does about a broker that answers its heartbeats and makes no replication progress (#238): it is
/// passed over for new leaderships and new replicas while there is another broker for them, and keeps what it has. A
/// real single-node Raft, so every decision is proposed, committed and applied; broker 7 is the stalled one.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class StalledBrokerControllerTests : IAsyncLifetime
{
    private const int Self = 0;
    private const int Stalled = 7;
    private const int Healthy = 8;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "surgewave-stalled-" + Guid.NewGuid().ToString("N"));
    private readonly ClusterState _state = new();

    private LogManager _logs = null!;
    private ReplicaManager _replicas = null!;
    private ClusterController _controller = null!;
    private RaftNode _node = null!;

    public async ValueTask InitializeAsync()
    {
        var config = new ClusteringConfig
        {
            BrokerId = Self,
            Host = "localhost",
            Port = 9092,
            ReplicationPort = 10092,
            RaftElectionTimeoutMinMs = 50,
            RaftElectionTimeoutMaxMs = 100,
            RaftHeartbeatIntervalMs = 25,
            RaftDataDirectory = Path.Combine(_root, "raft"),
            // What the controller waits before it holds a broker to be stalled. No host allows as little.
            NativeSessionTimeoutMs = 200,
        };
        _logs = new LogManager(Path.Combine(_root, "logs"), new MemoryLogSegmentFactory());
        _replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, _state, _logs, config, new TcpPeerTransport());
        _controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, _replicas, config);
        _node = new RaftNode(
            NullLogger<RaftNode>.Instance, config, new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            new SingleNodeRaftTransport(), new MetadataStateMachine(NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(config, _state)));
        _controller.SetRaftNode(_node);
        _state.AddBroker(new BrokerNode { BrokerId = Stalled, Host = "10.0.0.7", Port = 9092 });
        _state.AddBroker(new BrokerNode { BrokerId = Healthy, Host = "10.0.0.8", Port = 9092 });

        await _controller.StartAsync(CancellationToken.None);
        Assert.True(await _controller.WaitForOfficeAsync(TimeSpan.FromSeconds(30)));
    }

    public async ValueTask DisposeAsync()
    {
        await _node.DisposeAsync();
        await _controller.DisposeAsync();
        await _replicas.DisposeAsync();
        _logs.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
    }

    [Fact(Timeout = 60_000)]
    public async Task AStalledBrokerIsPassedOverWhileThereIsAnother()
    {
        var ct = TestContext.Current.CancellationToken;
        var led = Partition("led", leader: Stalled, replicas: [Stalled, Healthy], isr: [Stalled, Healthy]);
        var traffic = Partition("traffic", leader: Self, replicas: [Self, Healthy, Stalled], isr: [Self, Healthy]);
        // The follower keeps up with nobody but one that keeps up with it: "led" counts for what it serves only.
        await ClientDrive.UntilAsync(() => Task.FromResult(_controller.IsStalled(Stalled)), TimeSpan.FromSeconds(30), ct);
        Assert.True(_controller.IsStalled(Stalled));
        Assert.False(_controller.IsStalled(Healthy));

        // New topics go to the others, and their replicas on it come last and outside the ISR.
        Assert.True(await _controller.CreateTopicAsync("two", 6, 2, config: null, replicaAssignment: null, ct));
        Assert.True(await _controller.CreateTopicAsync("three", 6, 3, config: null, replicaAssignment: null, ct));
        for (var partition = 0; partition < 6; partition++)
        {
            Assert.Equal([Self, Healthy], State("two", partition).Replicas.Order());
            Assert.Equal(Stalled, State("three", partition).Replicas[2]);
            Assert.Equal([Self, Healthy], State("three", partition).Isr.Order());
        }

        // It leads where nobody else can, and keeps what it leads.
        var alone = Partition("alone", leader: -1, replicas: [Self, Stalled], isr: [Stalled]);
        Assert.True(await _controller.ElectLeaderAsync(alone, preferredLeader: null, ct));
        Assert.Equal(Stalled, _state.GetPartitionState(alone)!.LeaderBrokerId);
        Assert.Equal(Stalled, _state.GetPartitionState(led)!.LeaderBrokerId);

        // Of two in-sync replicas the other one is elected, though it comes second. Last, as it is in sync with a
        // leader from here on.
        var contested = Partition("contested", leader: -1, replicas: [Self, Stalled, Healthy], isr: [Stalled, Healthy]);
        Assert.True(await _controller.ElectLeaderAsync(contested, preferredLeader: null, ct));
        Assert.Equal(Healthy, _state.GetPartitionState(contested)!.LeaderBrokerId);

        // It has caught up.
        _state.UpdateIsr(traffic, [Self, Healthy, Stalled]);
        Assert.True(await ClientDrive.UntilAsync(
            () => Task.FromResult(!_controller.IsStalled(Stalled)), TimeSpan.FromSeconds(30), ct));
        Assert.True(await _controller.CreateTopicAsync("again", 6, 3, config: null, replicaAssignment: null, ct));
        Assert.Contains(Enumerable.Range(0, 6), partition => State("again", partition).LeaderBrokerId == Stalled);
    }

    private PartitionState State(string topic, int partition) =>
        _state.GetPartitionState(new TopicPartition { Topic = topic, Partition = partition })!;

    private TopicPartition Partition(string topic, int leader, List<int> replicas, List<int> isr)
    {
        var tp = new TopicPartition { Topic = topic, Partition = 0 };
        _state.AssignReplicas(tp, replicas, 1);
        _state.UpdateIsr(tp, isr);
        _state.ElectLeader(tp, leader);
        return tp;
    }
}
