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
/// A controller that leaves hands its partitions to brokers that are there, and stops trying once a decision does
/// not commit (#255).
/// </summary>
/// <remarks>
/// It took the successor from the ISR as it stood, which may still hold a broker that is gone: the partition was
/// then led by nobody the moment the controller had left. And a controller without its quorum waited five seconds
/// for the commit of each hand-over in turn, none of which could come, and spent its whole shutdown on that. A real
/// Raft node; the other broker is a replica whose health, and whose answers to the log, the test sets.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class GracefulShutdownHandoverTests : IAsyncDisposable
{
    private const int Self = 1;
    private const int Other = 2;

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    private readonly string _raftDir = Path.Combine(Path.GetTempPath(), "surgewave-handover-" + Guid.NewGuid().ToString("N"));
    private readonly string _logDir = Path.Combine(Path.GetTempPath(), "surgewave-handover-logs-" + Guid.NewGuid().ToString("N"));
    private readonly ClusterState _state = new();
    private readonly List<IAsyncDisposable> _disposables = [];
    private LogManager? _logs;

    public async ValueTask DisposeAsync()
    {
        foreach (var disposable in _disposables)
            await disposable.DisposeAsync();
        _logs?.Dispose();
        try { Directory.Delete(_raftDir, recursive: true); } catch { /* best-effort cleanup */ }
        try { Directory.Delete(_logDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task APartitionIsNotHandedToAnInSyncReplicaThatIsGone()
    {
        var ct = TestContext.Current.CancellationToken;
        var (controller, node, heartbeats) = NewController(new SingleNodeRaftTransport(), voters: [Self]);
        var tp = Partition(0);
        await TakeOfficeAsync(controller, ct);

        // In the ISR still, and held to be failed: its heartbeats stopped.
        for (var i = 0; i < 3; i++)
            heartbeats.AllBrokerHealth[Other].RecordFailure();
        await heartbeats.CheckBrokerHealthAsync(ct);
        _state.UpdateIsr(tp, [Self, Other]);
        Assert.False(heartbeats.IsBrokerAlive(Other));
        var index = node.LastLogIndex;

        await controller.GracefulShutdownAsync(Bound, ct).WaitAsync(Bound, ct);

        Assert.Equal(Self, _state.GetPartitionState(tp)!.LeaderBrokerId);
        Assert.Equal(0, HandoversBehind(node, index));
    }

    [Fact]
    public async Task WhenAHandoverDoesNotCommit_TheOthersAreNotTried()
    {
        var ct = TestContext.Current.CancellationToken;
        var peer = new VotingPeer();
        var (controller, node, _) = NewController(peer, voters: [Self, Other]);
        await TakeOfficeAsync(controller, ct);
        var partitions = Enumerable.Range(0, 4).Select(Partition).ToList();

        // From here on the other voter takes no entry: the controller leads, and nothing it decides commits.
        peer.TakesEntries = false;
        var index = node.LastLogIndex;

        // Longer than the wait for one commit, shorter than the wait for four.
        await controller.GracefulShutdownAsync(TimeSpan.FromSeconds(12), ct).WaitAsync(Bound, ct);

        // One hand-over was proposed and waited for; the three behind it would have waited as long, each.
        Assert.Equal(1, HandoversBehind(node, index));
        Assert.All(partitions, tp => Assert.Equal(Self, _state.GetPartitionState(tp)!.LeaderBrokerId));
    }

    [Fact]
    public async Task AControllerThatIsTheOnlyVoterDoesNotWaitForAnotherLeader()
    {
        // Half the shutdown timeout of every broker that runs alone went into waiting for a leader that could not
        // come: there is no other voter to elect.
        var ct = TestContext.Current.CancellationToken;
        var (controller, node, _) = NewController(new SingleNodeRaftTransport(), voters: [Self]);
        await TakeOfficeAsync(controller, ct);

        var graceful = await controller.GracefulShutdownAsync(TimeSpan.FromMinutes(10), ct).WaitAsync(Bound, ct);

        Assert.True(graceful);
        Assert.False(node.IsLeader);
    }

    // The leadership decisions in the log behind an index. What a controller writes as it takes office may still be
    // on its way when the test looks, so the entries are counted by what they are.
    private static int HandoversBehind(RaftNode node, long index) =>
        Enumerable.Range(1, (int)(node.LastLogIndex - index))
            .Count(i => node.LogEntryAt(index + i)?.CommandType == MetadataCommandType.LeaderChanged);

    // A partition this broker leads, with the other broker in sync.
    private TopicPartition Partition(int partition)
    {
        var tp = new TopicPartition { Topic = "orders", Partition = partition };
        _state.AssignReplicas(tp, [Self, Other], 1);
        _state.UpdateIsr(tp, [Self, Other]);
        return tp;
    }

    private (ClusterController Controller, RaftNode Node, HeartbeatManager Heartbeats) NewController(IRaftTransport transport, int[] voters)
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
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = _raftDir,
        };

        _logs = new LogManager(_logDir, new MemoryLogSegmentFactory());
        var replicaManager = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _state, _logs, config,
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport());
        var controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, replicaManager, config);
        var node = new RaftNode(
            NullLogger<RaftNode>.Instance, config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            transport,
            new MetadataStateMachine(
                NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(config, _state)),
            new ConfiguredVoterSet(voters));

        // Never started: the test sets the other broker's health itself. It is watched and alive to begin with.
        var heartbeats = new HeartbeatManager(NullLogger<HeartbeatManager>.Instance, _state, config);
        _ = heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Self, 0));
        controller.SetHeartbeatManager(heartbeats);
        controller.SetRaftNode(node);

        _disposables.Add(controller);
        _disposables.Add(heartbeats);
        _disposables.Add(node);
        return (controller, node, heartbeats);
    }

    private async Task TakeOfficeAsync(ClusterController controller, CancellationToken ct)
    {
        await controller.StartAsync(ct);
        while (true)
        {
            var changed = _state.MembershipChanged;
            if (controller.IsController)
                return;
            await changed.WaitAsync(Bound, ct);
        }
    }

    /// <summary>The other voter: grants its vote, and takes the leader's entries for as long as the test lets it.</summary>
    private sealed class VotingPeer : IRaftTransport
    {
        public volatile bool TakesEntries = true;

        public IReadOnlyList<int> GetPeerIds() => [Other];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, true));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => Task.FromResult(new RequestVoteResponse(request.Term, true));

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
            => Task.FromResult(TakesEntries || request.Entries.Length == 0
                ? new AppendEntriesResponse(request.Term, true, request.PrevLogIndex + request.Entries.Length)
                : new AppendEntriesResponse(request.Term, false, 0));
    }
}
