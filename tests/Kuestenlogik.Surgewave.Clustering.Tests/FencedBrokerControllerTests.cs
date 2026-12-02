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
/// What a broker's fence drives at the controller (#326), as at Kafka's: a fenced broker leads nothing another
/// in-sync replica can lead, is elected for nothing, and gets the replicas of a new topic only where the unfenced
/// brokers do not carry its replication factor — never the first, which leads. Only DescribeCluster asked for the
/// fence; leaderships moved by the failure detector alone, and every registered broker was placed on alike.
/// </summary>
/// <remarks>
/// A real single-node Raft, so every decision is proposed, committed and applied. No failure detector: every broker
/// counts as alive, so what moves here moves by the fence.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class FencedBrokerControllerTests : IAsyncLifetime
{
    private const int SelfBrokerId = 0;
    private const int FencedBrokerId = 7;
    private const int OtherBrokerId = 8;

    private readonly string _raftDir = Path.Combine(Path.GetTempPath(), "surgewave-fenced-raft-" + Guid.NewGuid().ToString("N"));
    private readonly string _logDir = Path.Combine(Path.GetTempPath(), "surgewave-fenced-logs-" + Guid.NewGuid().ToString("N"));

    private ClusterState _state = null!;
    private LogManager _logs = null!;
    private ReplicaManager _replicas = null!;
    private ClusterMembershipService _membership = null!;
    private ClusterController _controller = null!;
    private RaftNode _raftNode = null!;

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var config = new ClusteringConfig
        {
            BrokerId = SelfBrokerId,
            Host = "localhost",
            Port = 9092,
            ReplicationPort = 10092,
            RaftElectionTimeoutMinMs = 150,
            RaftElectionTimeoutMaxMs = 300,
            RaftHeartbeatIntervalMs = 50,
            RaftDataDirectory = _raftDir,
        };

        _state = new ClusterState();
        _logs = new LogManager(_logDir, new MemoryLogSegmentFactory());
        _replicas = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _state, _logs, config,
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport());
        _controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, _replicas, config);
        _membership = new ClusterMembershipService(
            new ClusterIdManager(config, NullLogger<ClusterIdManager>.Instance), _state,
            NullLogger<ClusterMembershipService>.Instance);
        _controller.SetMembership(_membership);
        _raftNode = new RaftNode(
            NullLogger<RaftNode>.Instance, config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            new SingleNodeRaftTransport(),
            new MetadataStateMachine(NullLogger<MetadataStateMachine>.Instance, _state, _membership));

        // Two more brokers, registered as a committed entry would register them: fenced, as every registration starts.
        // On loopback ports nobody listens on: this broker follows the partitions they lead, and is refused at once.
        var ports = TestPorts.Reserve(2);
        foreach (var (brokerId, port) in new[] { (FencedBrokerId, ports[0]), (OtherBrokerId, ports[1]) })
        {
            _membership.ApplyReplicatedRegistration(
                brokerId, Guid.NewGuid(), epoch: brokerId, "127.0.0.1", port, rack: null,
                InterBrokerProtocolFeature.Native, replicationPort: null);
        }

        _controller.SetRaftNode(_raftNode);
        await _controller.StartAsync(ct);
        Assert.True(
            await _controller.WaitForOfficeAsync(TimeSpan.FromSeconds(10)),
            "the single-node Raft never became leader, so the controller path was never reached");

        // The controller unfences itself; the two others by the heartbeat that says they applied their registration.
        await FenceAppliedAsync(SelfBrokerId, fenced: false, bringAbout: null, ct);
        await FenceAppliedAsync(FencedBrokerId, fenced: false, () => Heartbeat(FencedBrokerId, wantFence: false), ct);
        await FenceAppliedAsync(OtherBrokerId, fenced: false, () => Heartbeat(OtherBrokerId, wantFence: false), ct);
    }

    public async ValueTask DisposeAsync()
    {
        await _raftNode.DisposeAsync();
        await _controller.DisposeAsync();
        await _replicas.DisposeAsync();
        _logs.Dispose();
        try { Directory.Delete(_raftDir, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
        try { Directory.Delete(_logDir, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
    }

    [Fact(Timeout = 60_000)]
    public async Task AFencedBrokerLosesItsLeadershipToAnInSyncReplicaAndStaysInTheIsr()
    {
        var ct = TestContext.Current.CancellationToken;
        var led = Partition("led-by-fenced", leader: FencedBrokerId, FencedBrokerId, OtherBrokerId);
        var followed = Partition("followed-by-fenced", leader: OtherBrokerId, OtherBrokerId, FencedBrokerId);

        await FenceAsync(ct);
        await UntilAsync(() => _state.GetPartitionState(led)!.LeaderBrokerId == OtherBrokerId, ct);

        // Whether it is in sync is the partition leader's to say, from what it fetches.
        Assert.Equal([FencedBrokerId, OtherBrokerId], _state.GetIsrSnapshot(led).Order());
        Assert.Equal(OtherBrokerId, _state.GetPartitionState(followed)!.LeaderBrokerId);
    }

    [Fact(Timeout = 60_000)]
    public async Task APartitionNoOtherInSyncReplicaCanLeadIsLeftWithoutALeaderUntilTheBrokerIsUnfenced()
    {
        var ct = TestContext.Current.CancellationToken;
        var alone = Partition("only-the-fenced-in-sync", leader: FencedBrokerId, FencedBrokerId);

        await FenceAsync(ct);
        await UntilAsync(() => _state.GetPartitionState(alone)!.LeaderBrokerId == -1, ct);
        Assert.Equal([FencedBrokerId], _state.GetIsrSnapshot(alone));

        await FenceAppliedAsync(FencedBrokerId, fenced: false, () => Heartbeat(FencedBrokerId, wantFence: false), ct);
        await UntilAsync(() => _state.GetPartitionState(alone)!.LeaderBrokerId == FencedBrokerId, ct);
    }

    [Fact(Timeout = 60_000)]
    public async Task AFencedBrokerIsNotElectedThoughItIsInSyncAndAskedFor()
    {
        var ct = TestContext.Current.CancellationToken;
        var tp = Partition("fenced-is-preferred", leader: OtherBrokerId, FencedBrokerId, OtherBrokerId);
        await FenceAsync(ct);

        Assert.True(await _controller.ElectLeaderAsync(tp, preferredLeader: FencedBrokerId, ct));

        Assert.Equal(OtherBrokerId, _state.GetPartitionState(tp)!.LeaderBrokerId);
    }

    [Fact(Timeout = 60_000)]
    public async Task TheReplicasOfANewTopicArePlacedOnTheUnfencedBrokers()
    {
        var ct = TestContext.Current.CancellationToken;
        await FenceAsync(ct);

        Assert.True(await _controller.CreateTopicAsync("placed", 6, 2, config: null, replicaAssignment: null, ct));

        Assert.All(Enumerable.Range(0, 6), partition =>
        {
            var replicas = _state.ReplicasOf(new TopicPartition { Topic = "placed", Partition = partition });
            Assert.Equal(2, replicas.Count);
            Assert.DoesNotContain(FencedBrokerId, replicas);
        });
    }

    [Fact(Timeout = 60_000)]
    public async Task AFencedBrokerGetsAReplicaOnlyWhereTheUnfencedDoNotCarryTheReplicationFactorAndNeverLeads()
    {
        var ct = TestContext.Current.CancellationToken;
        await FenceAsync(ct);

        Assert.True(await _controller.CreateTopicAsync("all-three", 6, 3, config: null, replicaAssignment: null, ct));

        Assert.All(Enumerable.Range(0, 6), partition =>
        {
            var tp = new TopicPartition { Topic = "all-three", Partition = partition };
            var replicas = _state.ReplicasOf(tp);
            Assert.Equal([SelfBrokerId, FencedBrokerId, OtherBrokerId], replicas.Order());
            Assert.Equal(FencedBrokerId, replicas[^1]);
            Assert.NotEqual(FencedBrokerId, _state.GetPartitionState(tp)!.LeaderBrokerId);
            // It starts outside the ISR: it does not follow yet.
            Assert.DoesNotContain(FencedBrokerId, _state.GetIsrSnapshot(tp));
        });
    }

    [Fact(Timeout = 60_000)]
    public async Task AClientsOwnAssignmentIsLedByItsFirstReplicaThatIsNotFenced()
    {
        // The first replica of an assignment led the new partition whoever it was (#334); Kafka's controller starts
        // it with the first that is active, and with the active ones in sync.
        var ct = TestContext.Current.CancellationToken;
        await FenceAsync(ct);

        Assert.True(await _controller.CreateTopicAsync(
            "assigned", 2, 2, config: null,
            replicaAssignment: [[FencedBrokerId, OtherBrokerId], [SelfBrokerId, FencedBrokerId]], ct));

        var first = new TopicPartition { Topic = "assigned", Partition = 0 };
        var second = new TopicPartition { Topic = "assigned", Partition = 1 };
        Assert.Equal([FencedBrokerId, OtherBrokerId], _state.ReplicasOf(first)); // the preferred leader stays the first
        Assert.Equal(OtherBrokerId, _state.GetPartitionState(first)!.LeaderBrokerId);
        Assert.Equal([OtherBrokerId], _state.GetIsrSnapshot(first));
        Assert.Equal(SelfBrokerId, _state.GetPartitionState(second)!.LeaderBrokerId);
        Assert.Equal([SelfBrokerId], _state.GetIsrSnapshot(second));
    }

    [Fact(Timeout = 60_000)]
    public async Task ABrokerThatRegistersAnewLosesWhatItLedBeforeItRestarted()
    {
        // A new registration starts fenced and no fence entry says so (#334): what the broker led stayed with it
        // until the failure detector noticed, or the next controller looked.
        var ct = TestContext.Current.CancellationToken;
        var led = Partition("led-by-restarted", leader: FencedBrokerId, FencedBrokerId, OtherBrokerId);

        _membership.ApplyReplicatedRegistration(
            FencedBrokerId, Guid.NewGuid(), epoch: 99, "127.0.0.1", TestPorts.Reserve(1)[0], rack: null,
            InterBrokerProtocolFeature.Native, replicationPort: null);

        await UntilAsync(() => _state.GetPartitionState(led)!.LeaderBrokerId == OtherBrokerId, ct);
        Assert.Equal([FencedBrokerId, OtherBrokerId], _state.GetIsrSnapshot(led).Order());
    }

    [Fact(Timeout = 60_000)]
    public async Task ABrokerKnownFromTheConfigurationAloneIsFencedUntilItRegisters()
    {
        // A broker the cluster state holds from ClusterNodes and the membership has no registration of was taken
        // as unfenced (#334): replicas were placed on it first, and it was elected.
        var ct = TestContext.Current.CancellationToken;
        const int configured = 9;
        _state.AddBroker(new BrokerNode { BrokerId = configured, Host = "127.0.0.1", Port = TestPorts.Reserve(1)[0] });

        Assert.True(await _controller.CreateTopicAsync("before-it-registers", 6, 3, config: null, replicaAssignment: null, ct));
        Assert.All(Enumerable.Range(0, 6), partition => Assert.DoesNotContain(
            configured, _state.ReplicasOf(new TopicPartition { Topic = "before-it-registers", Partition = partition })));

        var tp = new TopicPartition { Topic = "names-the-configured", Partition = 0 };
        _state.AssignReplicas(tp, [OtherBrokerId, configured], 1);
        _state.UpdateIsr(tp, [OtherBrokerId, configured]);
        _state.ElectLeader(tp, OtherBrokerId);
        Assert.True(await _controller.ElectLeaderAsync(tp, preferredLeader: configured, ct));
        Assert.Equal(OtherBrokerId, _state.GetPartitionState(tp)!.LeaderBrokerId);
    }

    private TopicPartition Partition(string topic, int leader, params int[] isr)
    {
        var tp = new TopicPartition { Topic = topic, Partition = 0 };
        _state.AssignReplicas(tp, [FencedBrokerId, OtherBrokerId], 1);
        _state.UpdateIsr(tp, [.. isr]);
        _state.ElectLeader(tp, leader);
        return tp;
    }

    // The broker asks to be fenced, as one that shuts down does; the controller writes it to the log.
    private Task FenceAsync(CancellationToken ct) =>
        FenceAppliedAsync(FencedBrokerId, fenced: true, () => Heartbeat(FencedBrokerId, wantFence: true), ct);

    private void Heartbeat(int brokerId, bool wantFence)
    {
        Assert.True(_membership.TryGetBrokerEpoch(brokerId, out var epoch));
        var outcome = _membership.Heartbeat(new BrokerHeartbeatInput(
            brokerId, epoch, CurrentMetadataOffset: epoch, WantFence: wantFence, WantShutDown: false, OfflineLogDirs: []));
        Assert.Equal(ClusterRpcStatus.None, outcome.Status);
    }

    // Completes when the fence state is applied from the metadata log; subscribed before what brings it about. A
    // heartbeat changes the controller's own record at once and the log's entry is applied after it, so what a
    // heartbeat brings about is waited for and not looked at: an entry still on its way would be applied over the next.
    private async Task FenceAppliedAsync(int brokerId, bool fenced, Action? bringAbout, CancellationToken ct)
    {
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnFenceApplied(int id, bool state)
        {
            if (id == brokerId && state == fenced)
                applied.TrySetResult();
        }

        _membership.FenceApplied += OnFenceApplied;
        try
        {
            bringAbout?.Invoke();
            if (bringAbout is not null || _membership.IsKnownFenced(brokerId) != fenced)
                await applied.Task.WaitAsync(ct);
        }
        finally
        {
            _membership.FenceApplied -= OnFenceApplied;
        }
    }

    // The handshake on applied metadata: the signal is taken before each look, so no change in between is missed.
    private async Task UntilAsync(Func<bool> condition, CancellationToken ct)
    {
        while (true)
        {
            var next = _state.PartitionsChanged;
            if (condition())
                return;
            await next.WaitAsync(ct);
        }
    }
}
