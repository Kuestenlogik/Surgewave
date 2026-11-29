using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A new partition starts with its live replicas in sync, as in Kafka (#306).
/// </summary>
/// <remarks>
/// A partition started with its leader as its only in-sync replica, and the others joined as they caught up. Their
/// logs are empty when the partition is created, so they are in sync from the start; leaving them out made the leader
/// the partition's last in-sync replica for as long as they took, and since #253 a leader that fails in that time
/// leaves the partition without one until it is back. The release pipeline of v0.7.0 met exactly that. A real
/// single-node Raft: the controller is broker 0, the other replica is broker 7, whose failure the test raises itself.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class NewPartitionIsrTests : IAsyncDisposable
{
    private const int Self = 0;
    private const int Other = 7;
    private const string Topic = "orders";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _raftDir = Path.Combine(Path.GetTempPath(), "surgewave-new-isr-" + Guid.NewGuid().ToString("N"));
    private readonly string _logDir = Path.Combine(Path.GetTempPath(), "surgewave-new-isr-logs-" + Guid.NewGuid().ToString("N"));

    private readonly ClusteringConfig _config;
    private readonly ClusterState _state = new();
    private readonly LogManager _logs;
    private readonly ClusterController _controller;
    private readonly HeartbeatManager _heartbeats;
    private readonly RaftNode _raftNode;

    public NewPartitionIsrTests()
    {
        _config = new ClusteringConfig
        {
            BrokerId = Self,
            Host = "localhost",
            Port = 9092,
            ReplicationPort = 10092,
            RaftElectionTimeoutMinMs = 50,
            RaftElectionTimeoutMaxMs = 100,
            RaftHeartbeatIntervalMs = 25,
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = _raftDir,
        };

        _logs = new LogManager(_logDir, new MemoryLogSegmentFactory());
        var replicaManager = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _state, _logs, _config,
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport());
        _controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, replicaManager, _config);
        _raftNode = new RaftNode(
            NullLogger<RaftNode>.Instance, _config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, _config),
            new SingleNodeRaftTransport(),
            new MetadataStateMachine(
                NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(_config, _state)));

        // Never started: the test runs the health check itself, so a failure is raised when the test says.
        _heartbeats = new HeartbeatManager(NullLogger<HeartbeatManager>.Instance, _state, _config);
        _controller.SetHeartbeatManager(_heartbeats);
        _controller.SetRaftNode(_raftNode);

        // Watched and alive, as a broker whose heartbeats arrive.
        _ = _heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Self, 0));
    }

    public async ValueTask DisposeAsync()
    {
        await _controller.DisposeAsync();
        await _heartbeats.DisposeAsync();
        await _raftNode.DisposeAsync();
        _logs.Dispose();
        try { Directory.Delete(_raftDir, recursive: true); } catch { /* best-effort cleanup */ }
        try { Directory.Delete(_logDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task ANewPartitionHasItsLiveReplicasInItsIsr()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);

        Assert.True(await _controller.CreateTopicAsync(Topic, 1, 2, config: null, [[Other, Self]], ct));

        Assert.Equal(Other, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal([Other, Self], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task AReplicaTheControllerHoldsToBeFailedIsNotInTheIsr()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        await FailTheOtherBrokerAsync(ct);

        Assert.True(await _controller.CreateTopicAsync(Topic, 1, 2, config: null, [[Self, Other]], ct));

        // It would hold up every acks=all produce until the leader gave up on it.
        Assert.Equal([Self], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task WhenTheLeaderOfAPartitionJustCreatedFails_ItsOtherReplicaLeads()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        Assert.True(await _controller.CreateTopicAsync(Topic, 1, 2, config: null, [[Other, Self]], ct));

        // At once: no replica has fetched anything, and there is nothing to fetch.
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId != Other, ct);

        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        await PartitionAsync(_ => _state.GetIsrSnapshot(Tp) is [Self], ct);
    }

    [Fact]
    public async Task AnAssignmentInTheLogThatNamesNoIsrStartsWithTheLeaderAlone()
    {
        // What a log written by 0.7.0 holds: the entry is applied as it was meant then.
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);

        await CommitAsync(
            MetadataCommandType.TopicCreated,
            JsonSerializer.SerializeToUtf8Bytes(
                new TopicCreatedCommand(Topic, Guid.NewGuid(), 1, 2, null, [new PartitionAssignment(0, [Other, Self], 1)]),
                ClusteringJsonContext.Default.TopicCreatedCommand),
            ct);

        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task AnAssignmentOfAPartitionThatExistsLeavesItsIsrAsItIs()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        Assert.True(await _controller.CreateTopicAsync(Topic, 1, 2, config: null, [[Other, Self]], ct));
        Assert.True(await _controller.UpdateIsrViaRaftAsync(Tp, [Other], ct));

        // The ISR an assignment names is where a partition starts, not where one that exists is put back to.
        await CommitAsync(
            MetadataCommandType.PartitionAssigned,
            JsonSerializer.SerializeToUtf8Bytes(
                new PartitionAssignedCommand(Topic, 0, [Other, Self], 1, [Other, Self]),
                ClusteringJsonContext.Default.PartitionAssignedCommand),
            ct);

        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    private async Task CommitAsync(MetadataCommandType type, byte[] data, CancellationToken ct)
    {
        var index = await _raftNode.ProposeAsync(type, data, ct);
        Assert.True(await _raftNode.WaitForCommitOfAsync(index, data, Bound, ct));
    }

    private async Task TakeOfficeAsync(CancellationToken ct)
    {
        await _controller.StartAsync(ct);
        while (true)
        {
            var changed = _state.MembershipChanged;
            if (_controller.IsController)
                return;
            await changed.WaitAsync(Bound, ct);
        }
    }

    // Past the failure count: the health check reports it failed, to the controller.
    private async Task FailTheOtherBrokerAsync(CancellationToken ct)
    {
        for (var i = 0; i < _config.MaxHeartbeatFailures; i++)
            _heartbeats.AllBrokerHealth[Other].RecordFailure();
        await _heartbeats.CheckBrokerHealthAsync(ct);
        Assert.False(_heartbeats.IsBrokerAlive(Other));
    }

    private async Task PartitionAsync(Func<PartitionState, bool> reached, CancellationToken ct)
    {
        while (true)
        {
            var changed = _state.PartitionsChanged;
            if (reached(_state.GetPartitionState(Tp)!))
                return;
            await changed.WaitAsync(Bound, ct);
        }
    }
}
