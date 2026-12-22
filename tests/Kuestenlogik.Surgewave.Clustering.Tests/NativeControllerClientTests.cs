using System.Net;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// #60 Inc5 — end-to-end coverage for the native controller→replica client: frames sent through the
/// pooled peer transport to a real TCP loopback listener, received by the
/// <see cref="NativeInterBrokerServer"/>, applied by <see cref="ClusterStateInterBrokerService"/>,
/// and acked back. This is the full native control-plane path both directions (controller push and
/// reverse ISR report), minus only the ReplicationServer port multiplex (covered by Inc4).
/// </summary>
public class NativeControllerClientTests : IAsyncLifetime
{
    private readonly CancellationTokenSource _cts = new(TimeSpan.FromSeconds(20));

    // Receiver (broker 2) — full native receive stack behind a TCP loopback listener.
    private readonly ClusterState _receiverState = new();
    private ReplicaManager _receiverReplicas = null!;
    private readonly NativeInterBrokerServerTests.StubIsrApplier _receiverIsrApplier = new();
    private readonly StubTopicCreator _receiverTopicCreator = new();
    private readonly StubLeaderElector _receiverElector = new();
    private Kuestenlogik.Surgewave.Transport.IPeerListener _listener = null!;
    private Task? _serverTask;

    // Sender (broker 1, the controller).
    private readonly ClusterState _senderState = new();
    private ConnectionPool _pool = null!;
    private NativeControllerClient _client = null!;

    public async ValueTask InitializeAsync()
    {
        var transport = new TcpPeerTransport();

        var receiverConfig = new ClusteringConfig { BrokerId = 2, Host = "localhost", Port = 9094, RebalanceCheckIntervalSeconds = 5 };
        var receiverLogs = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-test-{Guid.NewGuid():N}"),
            new MemoryLogSegmentFactory());
        _receiverReplicas = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _receiverState, receiverLogs, receiverConfig, transport);
        var server = new NativeInterBrokerServer(
            NullLogger<NativeInterBrokerServer>.Instance,
            new ClusterStateInterBrokerService(
                NullLogger<ClusterStateInterBrokerService>.Instance,
                _receiverState, _receiverReplicas, receiverLogs, localBrokerId: 2, _receiverIsrApplier,
                topicCreator: _receiverTopicCreator, leaderElector: _receiverElector));

        _listener = transport.CreateListener(new IPEndPoint(IPAddress.Loopback, 0));
        await _listener.StartAsync();

        // One connection, one stream, many sequential RPCs — matches how the pooled client reuses
        // its connection across sends.
        _serverTask = Task.Run(async () =>
        {
            await using var conn = await _listener.AcceptAsync(_cts.Token);
            await using var lease = await conn.AcceptInboundStreamAsync(_cts.Token);
            while (await server.HandleSingleAsync(lease.Stream, _cts.Token)) { }
        }, _cts.Token);

        // Sender: broker 1 is the controller at epoch 7; broker 2's ReplicationPort points at the listener.
        _senderState.ControllerId = 1;
        _senderState.ControllerEpoch = 7;
        _senderState.AddBroker(new BrokerNode { BrokerId = 1, Host = "localhost", Port = 9093 });
        _senderState.AddBroker(new BrokerNode
        {
            BrokerId = 2,
            Host = "127.0.0.1",
            Port = 9094,
            ReplicationPort = _listener.LocalEndPoint.Port,
        });

        var senderConfig = new ClusteringConfig { BrokerId = 1, Host = "localhost", Port = 9093, RebalanceCheckIntervalSeconds = 5 };
        _pool = new ConnectionPool(NullLogger<ConnectionPool>.Instance, transport);
        _client = new NativeControllerClient(_pool, _senderState, senderConfig, NullLogger<NativeControllerClient>.Instance);
    }

    public async ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _pool.Dispose();
        try { await (_serverTask ?? Task.CompletedTask); }
        catch (OperationCanceledException) { /* server loop ended by test teardown */ }
        await _listener.DisposeAsync();
        await _receiverReplicas.DisposeAsync();
        _cts.Dispose();
    }

    // #207 — a broker that is not the controller hands a topic creation to the controller, which creates it.
    [Fact]
    public async Task RequestCreateTopic_TheControllerCreatesTheTopicWithItsSettings()
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = true;

        var created = await _client.RequestCreateTopicAsync(
            "orders", partitions: 3, replicationFactor: 2, new Dictionary<string, string> { ["cleanup.policy"] = "compact" },
            replicaAssignment: null, _cts.Token);

        Assert.Equal(TopicCreationAnswer.Created, created);
        var request = Assert.Single(_receiverTopicCreator.Created);
        Assert.Equal(("orders", 3, (short)2), (request.Topic, request.Partitions, request.ReplicationFactor));
        Assert.Equal("compact", request.Config!["cleanup.policy"]);
        Assert.Null(request.Replicas);
    }

    // #321 — more partitions for a topic are the controller's to add: a broker asked for them hands the request on,
    // with the client's own placement of the new partitions when there is one.
    [Fact]
    public async Task RequestCreatePartitions_TheControllerIsAskedForTheTopicsNewCountAndTheClientsPlacement()
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = true;

        Assert.Equal(TopicCreationAnswer.Created, await _client.RequestCreatePartitionsAsync("orders", 5, replicaAssignment: null, _cts.Token));
        Assert.Equal(TopicCreationAnswer.Created, await _client.RequestCreatePartitionsAsync("orders", 7, [[2, 1], [1, 2]], _cts.Token));

        Assert.Equal(2, _receiverTopicCreator.Grown.Count);
        Assert.Equal(("orders", 5), (_receiverTopicCreator.Grown[0].Topic, _receiverTopicCreator.Grown[0].TotalPartitions));
        Assert.Null(_receiverTopicCreator.Grown[0].ReplicaAssignment);
        Assert.Equal(7, _receiverTopicCreator.Grown[1].TotalPartitions);
        Assert.Equal([[2, 1], [1, 2]], _receiverTopicCreator.Grown[1].ReplicaAssignment!.Select(r => r.ToArray()).ToArray());
    }

    [Fact]
    public async Task RequestCreatePartitions_ABrokerThatIsNoLongerTheControllerRefuses()
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = false;

        Assert.Equal(TopicCreationAnswer.NotController, await _client.RequestCreatePartitionsAsync("orders", 5, replicaAssignment: null, _cts.Token));
        Assert.Empty(_receiverTopicCreator.Grown);
    }

    // A topic's deletion is the controller's to write: a broker asked for it hands it on, with the id of the topic it
    // means, so a topic created since under the same name is not deleted.
    [Theory]
    [InlineData(true, TopicCreationAnswer.Created)]
    [InlineData(false, TopicCreationAnswer.NotController)]
    public async Task RequestDeleteTopic_TheControllerIsAskedForTheTopicWithItsId(bool isController, TopicCreationAnswer answer)
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = isController;
        var id = Guid.NewGuid();

        Assert.Equal(answer, await _client.RequestDeleteTopicAsync("orders", id, _cts.Token));

        Assert.Equal(isController ? [("orders", id)] : [], _receiverTopicCreator.Deleted);
    }

    // #297 — an election is the controller's to hold: a broker asked for one hands the request on and gets the
    // controller's own answer back, not only whether it did.
    [Theory]
    [InlineData(ClusterRpcStatus.None)]
    [InlineData(ClusterRpcStatus.ElectionNotNeeded)]
    [InlineData(ClusterRpcStatus.PreferredLeaderNotAvailable)]
    [InlineData(ClusterRpcStatus.EligibleLeadersNotAvailable)]
    public async Task RequestElectLeader_TheControllersAnswerComesBack(ClusterRpcStatus answer)
    {
        _senderState.ControllerId = 2;
        _receiverElector.IsController = true;
        _receiverElector.Answer = answer;
        var tp = new TopicPartition { Topic = "orders", Partition = 3 };

        Assert.Equal(answer, await _client.RequestElectLeaderAsync(tp, unclean: true, _cts.Token));
        Assert.Equal((tp, true), Assert.Single(_receiverElector.Asked));
    }

    [Fact]
    public async Task RequestElectLeader_ABrokerThatIsNoLongerTheControllerElectsNobody()
    {
        _senderState.ControllerId = 2;
        _receiverElector.IsController = false;

        Assert.Equal(ClusterRpcStatus.NotController,
            await _client.RequestElectLeaderAsync(new TopicPartition { Topic = "orders", Partition = 0 }, unclean: false, _cts.Token));
        Assert.Empty(_receiverElector.Asked);
    }

    private sealed class StubLeaderElector : IClusterLeaderElector
    {
        public bool IsController { get; set; }

        public ClusterRpcStatus Answer { get; set; }

        public List<(TopicPartition Tp, bool Unclean)> Asked { get; } = [];

        public Task<ClusterRpcStatus> ElectLeaderOnRequestAsync(TopicPartition tp, bool unclean, CancellationToken ct)
        {
            Asked.Add((tp, unclean));
            return Task.FromResult(Answer);
        }
    }

    // #202 — a client's own placement reaches the controller as the client chose it, in its order: the first replica is
    // the preferred leader.
    [Fact]
    public async Task RequestCreateTopic_TheControllerGetsTheClientsReplicaAssignment()
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = true;

        var created = await _client.RequestCreateTopicAsync(
            "orders", partitions: 2, replicationFactor: 2, config: null, replicaAssignment: [[2, 1], [1, 2]], _cts.Token);

        Assert.Equal(TopicCreationAnswer.Created, created);
        var request = Assert.Single(_receiverTopicCreator.Created);
        Assert.NotNull(request.Replicas);
        Assert.Equal([[2, 1], [1, 2]], request.Replicas.Select(r => r.ToArray()).ToArray());
    }

    // #207 — a broker that lost the controller role since the sender looked refuses; the sender reports failure, and
    // its client retries rather than the topic being created on one broker alone.
    [Fact]
    public async Task RequestCreateTopic_ABrokerThatIsNoLongerTheControllerRefuses()
    {
        _senderState.ControllerId = 2;
        _receiverTopicCreator.IsController = false;

        var created = await _client.RequestCreateTopicAsync("orders", 1, 1, null, null, _cts.Token);

        Assert.Equal(TopicCreationAnswer.NotController, created);
        Assert.Empty(_receiverTopicCreator.Created);
    }

    internal sealed class StubTopicCreator : IClusterTopicCreator
    {
        public bool IsController { get; set; }

        public List<(string Topic, int Partitions, short ReplicationFactor, Dictionary<string, string>? Config, IReadOnlyList<IReadOnlyList<int>>? Replicas)> Created { get; } = [];

        public Task<bool> CreateTopicAsync(
            string topic, int partitionCount, short replicationFactor, Dictionary<string, string>? config,
            IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
        {
            Created.Add((topic, partitionCount, replicationFactor, config, replicaAssignment));
            return Task.FromResult(true);
        }

        public List<(string Topic, Guid TopicId)> Deleted { get; } = [];

        public Task<bool> DeleteTopicAsync(string topic, Guid topicId, CancellationToken ct)
        {
            Deleted.Add((topic, topicId));
            return Task.FromResult(true);
        }

        public List<(string Topic, int TotalPartitions, IReadOnlyList<IReadOnlyList<int>>? ReplicaAssignment)> Grown { get; } = [];

        public Task<bool> AddPartitionsAsync(
            string topic, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
        {
            Grown.Add((topic, totalPartitions, replicaAssignment));
            return Task.FromResult(true);
        }
    }

    [Fact]
    public async Task NotifyIsrChanged_RemoteController_SendsNativeAlterPartition()
    {
        // Broker 2 (the receiver) is the controller from the sender's point of view.
        _senderState.ControllerId = 2;
        _receiverIsrApplier.IsController = true;
        var tp = new TopicPartition { Topic = "orders", Partition = 1 };
        _receiverIsrApplier.Result = new PartitionState { TopicPartition = tp, LeaderBrokerId = 1, LeaderEpoch = 3, Isr = [1, 2] };

        await _client.NotifyIsrChangedAsync(tp, leaderId: 1, leaderEpoch: 3, isr: [1, 2], _cts.Token);

        Assert.NotNull(_receiverIsrApplier.LastApply);
        var (rTp, leaderId, leaderEpoch) = (_receiverIsrApplier.LastApply!.Value.Tp, _receiverIsrApplier.LastApply.Value.LeaderId, _receiverIsrApplier.LastApply.Value.LeaderEpoch);
        Assert.Equal(tp, rTp);
        Assert.Equal(1, leaderId);
        Assert.Equal(3, leaderEpoch);
        Assert.Equal([1, 2], _receiverIsrApplier.LastApply.Value.NewIsr);
    }

    // The three push tests that stood here went with the pushes (#163 step 3): the controller no
    // longer sends UpdateMetadata, LeaderAndIsr or StopReplica, so this client no longer has them.
    // What it still does — reporting a partition leader's ISR to the controller — is above.
}
