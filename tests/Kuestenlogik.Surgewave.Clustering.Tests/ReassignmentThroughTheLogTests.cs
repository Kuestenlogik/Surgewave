using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Reassignment;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// Moving a partition's replicas through the metadata log (#249), by the rules of Kafka's controller: the new replicas
/// come in beside the old ones, and the old ones go once the new ones are in sync.
/// </summary>
/// <remarks>
/// A real single-node Raft: the controller is broker 0; brokers 7 and 8 are in the cluster state alone, and the test
/// says when they are in sync.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class ReassignmentThroughTheLogTests : IAsyncLifetime
{
    private const int Self = 0;
    private const string Topic = "orders";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _raftDir = Path.Combine(Path.GetTempPath(), "surgewave-moves-" + Guid.NewGuid().ToString("N"));
    private readonly string _logDir = Path.Combine(Path.GetTempPath(), "surgewave-moves-logs-" + Guid.NewGuid().ToString("N"));

    private readonly ClusteringConfig _config;
    private readonly ClusterState _state = new();
    private readonly LogManager _logs;
    private readonly ClusterController _controller;
    private readonly ReplicaManager _replicas;
    private readonly PartitionReassignmentManager _moves;
    private readonly RaftNode _raftNode;

    public ReassignmentThroughTheLogTests()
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
        _replicas = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _state, _logs, _config,
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport());
        _controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, _replicas, _config);
        _raftNode = new RaftNode(
            NullLogger<RaftNode>.Instance, _config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, _config),
            new SingleNodeRaftTransport(),
            new MetadataStateMachine(
                NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(_config, _state)));

        _controller.SetRaftNode(_raftNode);
        _moves = new PartitionReassignmentManager(
            NullLogger<PartitionReassignmentManager>.Instance, _state, _controller, _replicas, _logs, _config);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await _moves.DisposeAsync();
        await _controller.DisposeAsync();
        await _replicas.DisposeAsync();
        await _raftNode.DisposeAsync();
        _logs.Dispose();
        try { Directory.Delete(_raftDir, recursive: true); } catch { /* best-effort cleanup */ }
        try { Directory.Delete(_logDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task TheOldReplicasGoOnceTheNewOnesAreInSync()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self, 7], isr: [Self, 7]);
        await _moves.StartAsync(ct);

        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [8, 7], ct));

        var state = _state.GetPartitionState(Tp)!;
        Assert.Equal([8, 7, Self], _state.ReplicasOf(Tp));
        Assert.Equal([8], state.AddingReplicas);
        Assert.Equal([Self], state.RemovingReplicas);
        Assert.Equal(Self, state.LeaderBrokerId);
        var move = Assert.Single(_moves.GetActiveReassignments());
        Assert.Equal([Self, 7], move.OriginalReplicas.Order());
        Assert.Equal([8, 7], move.TargetReplicas);

        // The leader, which is taken out, hands over to a replica that stays before it goes.
        _state.AddToIsr(Tp, 8);
        await PartitionAsync(partition => !partition.IsReassigning, ct);
        Assert.Equal([8, 7], _state.ReplicasOf(Tp));
        Assert.Equal([7, 8], _state.GetIsrSnapshot(Tp).Order());
        Assert.Equal(8, state.LeaderBrokerId);
        Assert.Empty(_moves.GetActiveReassignments());
        Assert.Equal(ReassignmentStatus.Completed, await EndOfTheMoveAsync(ct));
    }

    [Fact]
    public async Task APlanIsOverWithItsLastMove_AndSaysSoWhenOneWasRefused()
    {
        // The monitor looks at the progress every hour: what ends the plan is the end of its moves (#332).
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self, 7], isr: [Self, 7]);
        await _moves.StartAsync(ct);
        await using var executor = new ReassignmentExecutor(
            NullLogger<ReassignmentExecutor>.Instance, _state, _moves, new ReassignmentPlanner(),
            new ReassignmentConfig { ProgressCheckInterval = TimeSpan.FromHours(1) });
        await executor.StartAsync(ct);
        var plan = new OnlineReassignmentPlan
        {
            Assignments =
            [
                new() { Topic = Topic, Partition = 0, CurrentReplicas = [Self, 7], TargetReplicas = [8, 7] },
                new() { Topic = Topic, Partition = 99, CurrentReplicas = [Self], TargetReplicas = [8] },
            ],
        };

        await executor.ExecuteAsync(plan, ct);
        await UntilAsync(() => plan.Assignments[1].Status == ReassignmentStatus.Failed, ct);
        Assert.Equal(ReassignmentPlanStatus.Executing, plan.Status);

        _state.AddToIsr(Tp, 8);
        await UntilAsync(() => plan.Status != ReassignmentPlanStatus.Executing, ct);

        Assert.Equal(ReassignmentPlanStatus.Failed, plan.Status);
        Assert.Equal(ReassignmentStatus.Completed, plan.Assignments[0].Status);
        Assert.Equal(ReassignmentStatus.Failed, plan.Assignments[1].Status);
    }

    // A plan's own report has no signal.
    private static async Task UntilAsync(Func<bool> reached, CancellationToken ct)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(Bound);
        while (!reached())
            await Task.Delay(10, bound.Token);
    }

    [Fact]
    public async Task AMoveIsTakenBack()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self, 7], isr: [Self, 7]);
        Assert.Equal(ClusterRpcStatus.NoReassignmentInProgress, await _moves.ReassignAsync(Tp, target: null, ct));

        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [Self, 8], ct));
        Assert.Equal([Self, 8, 7], _state.ReplicasOf(Tp));
        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, target: null, ct));

        Assert.Equal([Self, 7], _state.ReplicasOf(Tp));
        Assert.False(_state.GetPartitionState(Tp)!.IsReassigning);
        Assert.Equal(ReassignmentStatus.Cancelled, _moves.GetReassignment(Tp)!.Status);
    }

    [Fact]
    public async Task AMoveIsNotTakenBackToReplicasThatHaveFallenBehind()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [7], isr: [7]);
        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [Self, 8], ct));
        _state.UpdateIsr(Tp, [Self]);

        Assert.Equal(ClusterRpcStatus.InvalidReplicaAssignment, await _moves.ReassignAsync(Tp, target: null, ct));
        Assert.True(_state.GetPartitionState(Tp)!.IsReassigning);
    }

    [Fact]
    public async Task AnotherTargetTakesThePlaceOfAMoveUnderWay()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self], isr: [Self]);
        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [Self, 7], ct));
        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [Self, 8], ct));

        var state = _state.GetPartitionState(Tp)!;
        Assert.Equal([Self, 8, 7], _state.ReplicasOf(Tp));
        Assert.Equal([8], state.AddingReplicas);
        Assert.Equal([7], state.RemovingReplicas);
    }

    [Fact]
    public async Task ReplicasThatOnlyGoAreGoneAtOnce_AndAnotherOrderIsAnotherPreferredLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self, 7, 8], isr: [Self, 7, 8]);

        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [Self, 8], ct));
        Assert.Equal([Self, 8], _state.ReplicasOf(Tp));
        Assert.Equal([Self, 8], _state.GetIsrSnapshot(Tp));

        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [8, Self], ct));
        Assert.Equal([8, Self], _state.ReplicasOf(Tp));
        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);
    }

    [Fact]
    public async Task WhatCannotBeDoneIsRefused_AndReportedAsFailedInAPlan()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.Equal(ClusterRpcStatus.NotController, await _moves.ReassignAsync(Tp, [7], ct));
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self], isr: [Self]);

        Assert.Equal(ClusterRpcStatus.UnknownTopicOrPartition, await _moves.ReassignAsync(Tp with { Partition = 9 }, [7], ct));
        Assert.Equal(ClusterRpcStatus.InvalidReplicaAssignment, await _moves.ReassignAsync(Tp, [], ct));
        Assert.Equal(ClusterRpcStatus.InvalidReplicaAssignment, await _moves.ReassignAsync(Tp, [7, 7], ct));

        Assert.True(await _moves.ExecuteReassignmentAsync(
            new ReassignmentPlan { Partitions = [new PartitionReassignment { Topic = Topic, Partition = 0, Replicas = [Self, 99] }] }, ct));
        var refused = _moves.GetReassignment(Tp)!;
        Assert.Equal(ReassignmentStatus.Failed, refused.Status);
        Assert.Contains("99", refused.ErrorMessage, StringComparison.Ordinal);
        Assert.Equal([Self], _state.ReplicasOf(Tp));
    }

    [Fact]
    public async Task AMoveIsPartOfTheSnapshotOfTheMetadata()
    {
        var ct = TestContext.Current.CancellationToken;
        await TakeOfficeAsync(ct);
        GivenThePartition(replicas: [Self], isr: [Self]);
        Assert.Equal(ClusterRpcStatus.None, await _moves.ReassignAsync(Tp, [7], ct));

        var restored = new ClusterState();
        var machine = new MetadataStateMachine(
            NullLogger<MetadataStateMachine>.Instance, restored, TestRaftNode.NewMembership(_config, restored));
        await machine.RestoreFromSnapshotAsync(await new MetadataStateMachine(
            NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(_config, _state)).CreateSnapshotAsync(ct), ct);

        var move = Assert.Single(restored.PartitionsInReassignment());
        Assert.Equal([7], move.Adding);
        Assert.Equal([Self], move.Removing);
        Assert.Equal([7], move.Target);
    }

    [Fact]
    public async Task ABrokerTakenOutDeletesItsLogLater_UnlessItIsAReplicaAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartition(replicas: [Self, 7], isr: [Self, 7]);
        await _replicas.BecomeLeaderAsync(Tp, 1, ct);
        await _logs.GetOrCreateLog(Tp).AppendBatchAsync(TestRecordBatch.Create(1), ct);

        // Taken out and in again, as a broker that starts reads it from its metadata log.
        _replicas.RetireReplica(Tp);
        Assert.False(_replicas.IsLeader(Tp));
        _replicas.RetiredLogDelay = TimeSpan.Zero;
        await _replicas.DeleteRetiredLogsAsync(ct);
        Assert.NotNull(_logs.GetLog(Tp));

        Assert.NotNull(_state.ReassignReplicas(Tp, [Self, 7], [], []));
        _state.ElectLeader(Tp, 7);
        Assert.NotNull(_state.ReassignReplicas(Tp, [7], [], []));
        _replicas.RetireReplica(Tp);
        _replicas.RetiredLogDelay = TimeSpan.FromHours(1);
        await _replicas.DeleteRetiredLogsAsync(ct);
        Assert.NotNull(_logs.GetLog(Tp));

        _replicas.RetiredLogDelay = TimeSpan.Zero;
        await _replicas.DeleteRetiredLogsAsync(ct);
        Assert.Null(_logs.GetLog(Tp));
    }

    private void GivenThePartition(List<int> replicas, List<int> isr)
    {
        foreach (var broker in new[] { Self, 7, 8 })
            _state.AddBroker(new BrokerNode { BrokerId = broker, Host = "localhost", Port = 9092 + broker });
        _state.AddTopic(new TopicMetadata
        {
            Name = Topic,
            TopicId = Guid.NewGuid(),
            PartitionCount = 1,
            ReplicationFactor = (short)replicas.Count,
            Config = [],
            CreatedAt = DateTime.UtcNow,
        });
        _state.AssignReplicas(Tp, replicas, 1);
        _state.UpdateIsr(Tp, isr);
    }

    private async Task<ReassignmentStatus> EndOfTheMoveAsync(CancellationToken ct)
    {
        // The report follows the partition's change on the manager's own loop.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(Bound);
        while (_moves.GetReassignment(Tp)!.CompletedAt is null)
            await Task.Delay(10, bound.Token);
        return _moves.GetReassignment(Tp)!.Status;
    }

    private async Task TakeOfficeAsync(CancellationToken ct)
    {
        await _controller.StartAsync(ct);
        while (true)
        {
            var changed = _state.MembershipChanged;
            if (_controller.IsController)
                break;
            await changed.WaitAsync(Bound, ct);
        }

        await _controller.OfficeTaken.WaitAsync(Bound, ct);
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
