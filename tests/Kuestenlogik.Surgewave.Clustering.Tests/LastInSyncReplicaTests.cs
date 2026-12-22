using System.Text.Json;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using HeartbeatRequest = Kuestenlogik.Surgewave.Clustering.Cluster.HeartbeatRequest;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A partition whose last in-sync replica fails has no leader until that replica is back, unless its topic allows an
/// unclean election (#253).
/// </summary>
/// <remarks>
/// The controller took the failed broker out of the ISR, which left none, and elected any live replica: one that was
/// not in sync, so what the failed leader had acknowledged and the new one had not fetched was gone, while the broker
/// told clients <c>unclean.leader.election.enable</c> was <c>false</c>. Kafka keeps the last member in the ISR and
/// leaves the partition without a leader, and so does this. A real single-node Raft: the controller is broker 0, the
/// other replica is broker 7, whose failure and return the test raises itself. Every wait is for the partitions'
/// signal.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class LastInSyncReplicaTests : IAsyncLifetime
{
    private const int Self = 0;
    private const int Other = 7;
    private const string Topic = "orders";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _raftDir = Path.Combine(Path.GetTempPath(), "surgewave-last-isr-" + Guid.NewGuid().ToString("N"));
    private readonly string _logDir = Path.Combine(Path.GetTempPath(), "surgewave-last-isr-logs-" + Guid.NewGuid().ToString("N"));

    private readonly ClusteringConfig _config;
    private readonly ClusterState _state = new();
    private readonly LogManager _logs;
    private readonly ReplicaManager _replicaManager;
    private readonly ClusterController _controller;
    private readonly HeartbeatManager _heartbeats;
    private readonly RaftNode _raftNode;

    public LastInSyncReplicaTests()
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
        _replicaManager = new ReplicaManager(
            NullLogger<ReplicaManager>.Instance, _state, _logs, _config,
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport());
        _controller = new ClusterController(NullLogger<ClusterController>.Instance, _state, _replicaManager, _config);
        _raftNode = new RaftNode(
            NullLogger<RaftNode>.Instance, _config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, _config),
            new SingleNodeRaftTransport(),
            new MetadataStateMachine(
                NullLogger<MetadataStateMachine>.Instance, _state, TestRaftNode.NewMembership(_config, _state)));

        // Never started: the test runs the health check itself, so the failure is raised when the test says.
        _heartbeats = new HeartbeatManager(NullLogger<HeartbeatManager>.Instance, _state, _config);
        _controller.SetHeartbeatManager(_heartbeats);
        _controller.SetRaftNode(_raftNode);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await _controller.DisposeAsync();
        await _replicaManager.DisposeAsync();
        await _heartbeats.DisposeAsync();
        await _raftNode.DisposeAsync();
        _logs.Dispose();
        try { Directory.Delete(_raftDir, recursive: true); } catch { /* best-effort cleanup */ }
        try { Directory.Delete(_logDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task WhenTheOnlyInSyncReplicaFails_ThePartitionHasNoLeaderAndKeepsItsIsr()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        var epoch = _state.GetPartitionState(Tp)!.LeaderEpoch;

        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId != Other, ct);

        var partition = _state.GetPartitionState(Tp)!;
        Assert.Equal(-1, partition.LeaderBrokerId);
        Assert.Equal(epoch + 1, partition.LeaderEpoch);
        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task WhenTheLastInSyncReplicaIsBack_ItLeadsAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == -1, ct);
        var epoch = _state.GetPartitionState(Tp)!.LeaderEpoch;

        // Its heartbeat arrives again.
        _ = _heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Self, 0));
        await PartitionAsync(state => state.LeaderBrokerId == Other, ct);

        Assert.Equal(epoch + 1, _state.GetPartitionState(Tp)!.LeaderEpoch);
        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task WhenTheTopicAllowsAnUncleanElection_ALiveReplicaLeadsAndIsTheIsr()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone(uncleanLeaderElection: "true");
        await TakeOfficeAsync(ct);

        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == Self, ct);

        // The broker that was in sync is not any more: what it has and the new leader has not is no longer the log.
        await PartitionAsync(_ => _state.GetIsrSnapshot(Tp) is [Self], ct);
    }

    /// <summary>The controller's own setting is the default of the topics that set none; a topic's own goes first (#298).</summary>
    [Theory]
    [InlineData(null, Self)]
    [InlineData("false", -1)]
    public async Task WhenTheClusterAllowsUncleanElections_ATopicThatSetsNothingFollowsIt(string? topicSetting, int expectedLeader)
    {
        var ct = TestContext.Current.CancellationToken;
        _config.UncleanLeaderElectionEnable = true;
        GivenThePartitionLedByTheOtherBrokerAlone(topicSetting);
        await TakeOfficeAsync(ct);

        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId != Other, ct);

        Assert.Equal(expectedLeader, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal([expectedLeader < 0 ? Other : Self], _state.GetIsrSnapshot(Tp));
    }

    /// <summary>
    /// The new leader and the ISR it alone is are one entry of the log (#298): nobody sees the one without the other.
    /// </summary>
    [Fact]
    public async Task AnUncleanElectionIsOneEntryOfTheLog()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == -1, ct);
        var before = _raftNode.LastAppliedIndex;

        Assert.True(await _controller.ElectLeaderAsync(Tp, preferredLeader: null, unclean: true, ct));

        // The controller writes other entries in the meantime, which are not about this partition.
        var written = Enumerable.Range(1, (int)(_raftNode.LastAppliedIndex - before)).Select(i => _raftNode.LogEntryAt(before + i)!).ToList();
        Assert.DoesNotContain(written, e => e.CommandType == MetadataCommandType.IsrChanged);
        var election = Assert.Single(written, e => e.CommandType == MetadataCommandType.LeaderChanged
            && JsonSerializer.Deserialize(e.Data, ClusteringJsonContext.Default.LeaderChangedCommand)!.Topic == Topic);
        Assert.Equal([Self], JsonSerializer.Deserialize(election.Data, ClusteringJsonContext.Default.LeaderChangedCommand)!.Isr);
        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal([Self], _state.GetIsrSnapshot(Tp));
    }

    /// <summary>
    /// The log says who leads; the state elects nobody of its own (#298). An election committed after a reassignment
    /// took the elected broker out changes nothing, where any other replica was given the leadership before.
    /// </summary>
    [Fact]
    public async Task ALeaderInTheLogThatIsNoReplicaAnyMoreChangesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        var epoch = _state.GetPartitionState(Tp)!.LeaderEpoch;

        var data = JsonSerializer.SerializeToUtf8Bytes(
            new LeaderChangedCommand(Topic, 0, 42, epoch + 1), ClusteringJsonContext.Default.LeaderChangedCommand);
        var index = await _raftNode.ProposeAsync(MetadataCommandType.LeaderChanged, data, ct);
        Assert.True(await _raftNode.WaitForCommitOfAsync(index, data, Bound, ct));
        while (_raftNode.LastAppliedIndex < index)
            await Task.Yield();

        Assert.Equal(Other, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal(epoch, _state.GetPartitionState(Tp)!.LeaderEpoch);
        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    /// <summary>A replica of a partition without a leader neither leads nor follows, and says so (#298).</summary>
    [Fact]
    public async Task AReplicaOfAPartitionWithoutALeaderLetsGoOfTheLeadership()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await _replicaManager.BecomeLeaderAsync(Tp, 4, ct);
        Assert.True(_replicaManager.IsLeader(Tp));
        var told = new List<bool>();
        _replicaManager.LeadershipChanged += (_, isLeader) => told.Add(isLeader);

        _replicaManager.HaveNoLeader(Tp, 5);

        Assert.False(_replicaManager.IsLeader(Tp));
        Assert.Equal([false], told);
        Assert.Equal(-1, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal(5, _state.GetPartitionState(Tp)!.LeaderEpoch);
    }

    [Fact]
    public async Task AControllerThatTakesOfficeElectsTheLiveInSyncReplicaOfAPartitionWithoutALeader()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        // As the controller before left it, and the broker came back while there was none.
        _state.UpdatePartitionState(Tp, state => state.LeaderBrokerId = -1);
        _ = _heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Other, 0));

        await _controller.StartAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == Other, ct);

        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task AnElectionElectsNobodyWhereNoInSyncReplicaCanLead_UnlessItIsAnUncleanOne()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == -1, ct);

        // What a preferred election, a rebalance or a reassignment asks for.
        Assert.False(await _controller.ElectLeaderAsync(Tp, preferredLeader: Self, ct));
        Assert.Equal(-1, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));

        // What ElectLeaders asks for with the unclean election type.
        Assert.True(await _controller.ElectLeaderAsync(Tp, preferredLeader: null, unclean: true, ct));
        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal([Self], _state.GetIsrSnapshot(Tp));
    }

    [Fact]
    public async Task AnElectionAskedForByAnOperator_AnswersWhatKafkaAnswers()
    {
        // #297: the preferred replica is the partition's first, and it leads again only where it can.
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);

        Assert.Equal(ClusterRpcStatus.ElectionNotNeeded, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: false, ct));
        Assert.Equal(ClusterRpcStatus.ElectionNotNeeded, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: true, ct));
        Assert.Equal(ClusterRpcStatus.UnknownTopicOrPartition,
            await _controller.ElectLeaderOnRequestAsync(Tp with { Partition = 1 }, unclean: false, ct));

        // Without a live leader a preferred election finds none; an unclean one takes the replica that is not in sync.
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == -1, ct);
        Assert.Equal(ClusterRpcStatus.PreferredLeaderNotAvailable, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: false, ct));
        Assert.Equal(-1, _state.GetPartitionState(Tp)!.LeaderBrokerId);
        Assert.Equal(ClusterRpcStatus.None, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: true, ct));
        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);

        // The preferred replica is back but not in sync: this broker goes on leading.
        _ = _heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Self, 0));
        Assert.Equal(ClusterRpcStatus.PreferredLeaderNotAvailable, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: false, ct));
        Assert.Equal(Self, _state.GetPartitionState(Tp)!.LeaderBrokerId);

        // In sync again, it leads again.
        _state.UpdateIsr(Tp, [Self, Other]);
        Assert.Equal(ClusterRpcStatus.None, await _controller.ElectLeaderOnRequestAsync(Tp, unclean: false, ct));
        Assert.Equal(Other, _state.GetPartitionState(Tp)!.LeaderBrokerId);
    }

    [Fact]
    public async Task MetadataSaysThePartitionHasNoLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await _logs.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        await TakeOfficeAsync(ct);
        await FailTheOtherBrokerAsync(ct);
        await PartitionAsync(state => state.LeaderBrokerId == -1, ct);

        var handler = new MetadataApiHandler(new BrokerConfig { BrokerId = Self }, _logs, NullLogger<MetadataApiHandler>.Instance);
        handler.SetClusterState(_state);
        var response = Assert.IsType<MetadataResponse>(await handler.HandleAsync(
            new MetadataRequest
            {
                ApiKey = ApiKey.Metadata,
                ApiVersion = 9,
                CorrelationId = 1,
                ClientId = "client",
                Topics = [new MetadataRequest.MetadataRequestTopic { Name = Topic }],
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "client" },
            ct));

        var partition = Assert.Single(Assert.Single(response.Topics).Partitions);
        Assert.Equal(ErrorCode.LeaderNotAvailable, partition.ErrorCode);
        Assert.Equal(-1, partition.LeaderId);
        Assert.Equal([Other], partition.IsrNodes);
    }

    [Fact]
    public async Task ALeaderChangeToNoLeaderInTheLogLeavesTheIsrAsItIs()
    {
        var ct = TestContext.Current.CancellationToken;
        GivenThePartitionLedByTheOtherBrokerAlone();
        await TakeOfficeAsync(ct);
        var epoch = _state.GetPartitionState(Tp)!.LeaderEpoch;

        var data = JsonSerializer.SerializeToUtf8Bytes(
            new LeaderChangedCommand(Topic, 0, -1, epoch + 1), ClusteringJsonContext.Default.LeaderChangedCommand);
        var index = await _raftNode.ProposeAsync(MetadataCommandType.LeaderChanged, data, ct);
        Assert.True(await _raftNode.WaitForCommitOfAsync(index, data, Bound, ct));

        // Committed is not applied yet: the state machine says when it is.
        await PartitionAsync(state => state.LeaderBrokerId != Other, ct);

        var partition = _state.GetPartitionState(Tp)!;
        Assert.Equal(-1, partition.LeaderBrokerId);
        Assert.Equal(epoch + 1, partition.LeaderEpoch);
        Assert.Equal([Other], _state.GetIsrSnapshot(Tp));
    }

    // Two replicas, of which the other broker leads and is the only one in sync: this broker has fallen behind.
    private void GivenThePartitionLedByTheOtherBrokerAlone(string? uncleanLeaderElection = null)
    {
        _state.AddTopic(new TopicMetadata
        {
            Name = Topic,
            TopicId = Guid.NewGuid(),
            PartitionCount = 1,
            ReplicationFactor = 2,
            Config = uncleanLeaderElection is null ? [] : new() { ["unclean.leader.election.enable"] = uncleanLeaderElection },
            CreatedAt = DateTime.UtcNow,
        });
        _state.AssignReplicas(Tp, [Other, Self], 1);
        _state.ElectLeader(Tp, Other);
        _state.UpdateIsr(Tp, [Other]);

        // Watched and alive, as a broker whose heartbeats arrive.
        _ = _heartbeats.ProcessHeartbeat(new HeartbeatRequest(Other, 0, 0, Other, 0));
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

        // And has done what it does as it takes office, the last of which is to elect a leader where there is none:
        // that answered the entry of ALeaderChangeToNoLeaderInTheLogLeavesTheIsrAsItIs when it ran after it.
        await _controller.OfficeTaken.WaitAsync(Bound, ct);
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
