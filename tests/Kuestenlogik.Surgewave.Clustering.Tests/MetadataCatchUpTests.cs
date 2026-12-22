using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The startup handshake (#250): a broker says it has caught up with the metadata log only once it has applied it.
/// </summary>
/// <remarks>
/// A node starts with its log loaded and none of it applied, because the commit index is not persisted. A broker that
/// reported ready in that state answered a client from an empty state machine — a topic created before the restart
/// "does not exist" — or, while the log was being applied, from the middle of it: the topic without a config change
/// made after its creation ("retention.ms did not survive the restart"). Nothing here waits for time to pass: a
/// follower is handed its leader's requests one by one, and the lone voter is awaited on the handshake itself.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class MetadataCatchUpTests : IAsyncDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "surgewave-catch-up-" + Guid.NewGuid().ToString("N"));
    private readonly List<IAsyncDisposable> _disposables = [];
    private readonly List<IDisposable> _logManagers = [];

    public async ValueTask DisposeAsync()
    {
        foreach (var disposable in _disposables)
            await disposable.DisposeAsync();
        foreach (var logs in _logManagers)
            logs.Dispose();

        try { if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true); }
        catch (IOException) { /* a test host still holding the log file is not a failure */ }
    }

    [Fact]
    public async Task ARestartedLoneBrokerIsCaughtUpOnceItLeadsAndHasAppliedTheLogItStartedWith()
    {
        var ct = TestContext.Current.CancellationToken;
        var config = NewConfig(brokerId: 5);

        // What an earlier run of the broker left on disk: a topic, and a config change made after its creation.
        await new RaftPersistence(NullLogger<RaftPersistence>.Instance, config).AppendEntriesAsync(
        [
            Noop(index: 1, term: 1),
            TopicCreated(index: 2, term: 1, "payments", replicas: [5]),
            ConfigChanged(index: 3, term: 1, "payments", "retention.ms", "987654321"),
        ]);

        var broker = NewBroker(config, new SingleNodeRaftTransport());
        var leadership = new List<RaftLeadership>();
        broker.Node.LeadershipChanged += leadership.Add;

        // Not started, so nothing is applied, and the broker does not say otherwise.
        var caughtUp = broker.Controller.WaitForMetadataCaughtUpAsync(ct);
        Assert.False(caughtUp.IsCompleted);
        Assert.False(broker.Controller.IsMetadataCaughtUp);
        Assert.Null(broker.State.GetTopic("payments"));

        await broker.Controller.StartAsync(ct);
        await caughtUp;

        // Everything a client asks about is there on the line after the handshake: the broker leads and is the
        // controller, the topic has the config changed after its creation, and the broker runs the partition with it.
        Assert.True(broker.Controller.IsMetadataCaughtUp);
        Assert.True(broker.Node.IsCaughtUp);
        Assert.Contains(leadership, l => l.IsLeader);
        Assert.True(broker.Controller.IsController);
        Assert.Equal("987654321", broker.State.GetTopic("payments")!.Config["retention.ms"]);
        Assert.Equal("987654321", broker.Logs.GetTopicMetadata("payments")!.Config["retention.ms"]);
        Assert.True(broker.Replicas.IsLeader(new() { Topic = "payments", Partition = 0 }));
    }

    [Fact]
    public async Task AFollowerIsCaughtUpOnlyByACommitIndexOfItsLeadersOwnTerm()
    {
        var ct = TestContext.Current.CancellationToken;
        // Never started, so it does not campaign: what it knows is what the leader's requests below tell it.
        var follower = NewNode(NewConfig(brokerId: 2, quorum: "1@localhost:19091,2@localhost:19092,3@localhost:19093"), out var applied);
        var caughtUp = follower.WaitForCaughtUpAsync(ct);

        // The whole cluster restarted and node 1 won term 2. Its first request brings its log, with the no-op of its
        // term at the end, and the commit index of a node that has only just started: 0.
        RaftLogEntry[] log =
        [
            Noop(index: 1, term: 1),
            TopicCreated(index: 2, term: 1, "payments", replicas: [1]),
            ConfigChanged(index: 3, term: 1, "payments", "retention.ms", "987654321"),
            Noop(index: 4, term: 2),
        ];
        Assert.True((await follower.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 1, 0, 0, log, LeaderCommit: 0), ct)).Success);
        Assert.False(caughtUp.IsCompleted);
        Assert.Empty(applied);

        // A commit index short of the leader's no-op is what the leader knew as a follower of the term before. What
        // that term's leader committed after it is in the leader's log, and not known to be committed yet.
        Assert.True((await follower.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 1, 4, 2, [], LeaderCommit: 2), ct)).Success);
        Assert.False(caughtUp.IsCompleted);
        Assert.False(follower.IsCaughtUp);

        // The no-op committed: the leader's log up to it is committed, and the follower has applied all of it.
        Assert.True((await follower.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 1, 4, 2, [], LeaderCommit: 4), ct)).Success);
        await caughtUp;
        Assert.True(follower.IsCaughtUp);
        Assert.Equal([2L, 3L], applied);
        Assert.Equal(1, follower.LeaderId);
    }

    [Fact]
    public async Task ABrokerIsCaughtUpOnlyOnceTheRegistrationOfThisProcessIsApplied()
    {
        // A broker that had applied the log reported ready before the controller had registered it (#271). The
        // controller places a new topic's replicas on the brokers that are registered: a topic a client created
        // through the unregistered broker was placed without it.
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(
            NewConfig(brokerId: 2, quorum: "1@localhost:19091,2@localhost:19092,3@localhost:19093"), new UnreachablePeersTransport(),
            withMembership: true);
        var thisProcess = Guid.NewGuid();
        broker.Controller.SetLifecycleIncarnation(thisProcess);
        await broker.Controller.StartAsync(ct);
        var caughtUp = broker.Controller.WaitForMetadataCaughtUpAsync(ct);
        var node = broker.Node.WaitForCaughtUpAsync(ct);

        // Node 1 leads term 2. Its log holds what an earlier run of this broker registered, and the no-op of its term.
        RaftLogEntry[] log =
        [
            Noop(index: 1, term: 1),
            BrokerRegistered(index: 2, term: 1, brokerId: 2, incarnation: Guid.NewGuid()),
            Noop(index: 3, term: 2),
        ];
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 1, 0, 0, log, LeaderCommit: 3), ct)).Success);
        await node;
        await broker.Transitions.WhenCarriedOutAsync(ct);

        // The log is applied, and the broker is in it — as the process that ran before. Not this one.
        Assert.NotNull(broker.State.GetBroker(2));
        Assert.False(caughtUp.IsCompleted);
        Assert.False(broker.Controller.IsMetadataCaughtUp);

        // Another broker's registration is not this one's either.
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            2, 1, 3, 2, [BrokerRegistered(index: 4, term: 2, brokerId: 3, incarnation: thisProcess)], LeaderCommit: 4), ct)).Success);
        Assert.False(caughtUp.IsCompleted);

        // The controller registered this process, and the entry is applied here. The broker is fenced until the
        // controller has heard that it applied it (#326): no replica is placed on it, and Metadata does not name it.
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            2, 1, 4, 2, [BrokerRegistered(index: 5, term: 2, brokerId: 2, incarnation: thisProcess)], LeaderCommit: 5), ct)).Success);
        Assert.True(broker.Membership.IsKnownFenced(2));
        Assert.False(caughtUp.IsCompleted);

        // An unfence of the registration before this one — its epoch is that entry's index — is not this one's.
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            2, 1, 5, 2, [BrokerFenceChanged(index: 6, term: 2, brokerId: 2, brokerEpoch: 2, fenced: false)], LeaderCommit: 6), ct)).Success);
        Assert.False(caughtUp.IsCompleted);

        // The controller unfenced this process, and the entry is applied here.
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            2, 1, 6, 2, [BrokerFenceChanged(index: 7, term: 2, brokerId: 2, brokerEpoch: 5, fenced: false)], LeaderCommit: 7), ct)).Success);
        await caughtUp.WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.True(broker.Controller.IsMetadataCaughtUp);
    }

    [Fact]
    public async Task ABrokerKnowsItWhenItsMetadataMayBeOutOfDate()
    {
        // Catching up is said once. A broker cut off from the leader afterwards kept saying it was ready, with the
        // leaders and configs it last knew (#263).
        var ct = TestContext.Current.CancellationToken;
        var config = NewConfig(brokerId: 2, quorum: "1@localhost:19091,2@localhost:19092,3@localhost:19093");
        config.NativeSessionTimeoutMs = 60_000;
        var broker = NewBroker(config, new UnreachablePeersTransport(), withMembership: true);
        var thisProcess = Guid.NewGuid();
        broker.Controller.SetLifecycleIncarnation(thisProcess);
        await broker.Controller.StartAsync(ct);
        Assert.Equal(MetadataStanding.CatchingUp, broker.Controller.MetadataStanding);

        // Node 1 leads, registers this process and unfences it.
        RaftLogEntry[] log =
        [
            Noop(index: 1, term: 2),
            BrokerRegistered(index: 2, term: 2, brokerId: 2, incarnation: thisProcess),
            BrokerFenceChanged(index: 3, term: 2, brokerId: 2, brokerEpoch: 2, fenced: false),
        ];
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 1, 0, 0, log, LeaderCommit: 3), ct)).Success);
        await broker.Controller.WaitForMetadataCaughtUpAsync(ct).WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.Equal(MetadataStanding.Current, broker.Controller.MetadataStanding);

        // The leader falls silent, for longer than a session. The elections this node loses meanwhile are no contact.
        config.NativeSessionTimeoutMs = 500;
        Assert.True(ClientDrive.Until(
            () => broker.Controller.MetadataStanding == MetadataStanding.CutOff, TimeSpan.FromSeconds(30), ct));

        // It is back, and has nothing new to say.
        config.NativeSessionTimeoutMs = 60_000;
        var silence = broker.Node.SinceLeaderContact;
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            broker.Node.CurrentTerm, 1, 3, 2, [], LeaderCommit: 3), ct)).Success);
        Assert.True(broker.Node.SinceLeaderContact < silence);
        Assert.Equal(MetadataStanding.Current, broker.Controller.MetadataStanding);

        // The controller fences it, and unfences it.
        var term = broker.Node.CurrentTerm;
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            term, 1, 3, 2, [BrokerFenceChanged(index: 4, term, brokerId: 2, brokerEpoch: 2, fenced: true)], LeaderCommit: 4), ct)).Success);
        Assert.Equal(MetadataStanding.Fenced, broker.Controller.MetadataStanding);
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            term, 1, 4, term, [BrokerFenceChanged(index: 5, term, brokerId: 2, brokerEpoch: 2, fenced: false)], LeaderCommit: 5), ct)).Success);
        Assert.Equal(MetadataStanding.Current, broker.Controller.MetadataStanding);
    }

    [Fact]
    public async Task TheHeartbeatThatUnfencesIsAskedForWhenTheRegistrationOfThisProcessIsApplied()
    {
        // The controller unfences a broker by the heartbeat that says it has applied its registration. The loop sent
        // it an interval after it had registered; a broker is ready only once it is unfenced (#326), so the
        // heartbeat is asked for when the entry is applied — and not for another process's registration.
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(
            NewConfig(brokerId: 2, quorum: "1@localhost:19091,2@localhost:19092,3@localhost:19093"), new UnreachablePeersTransport(),
            withMembership: true);
        var thisProcess = Guid.NewGuid();
        var asked = 0;
        broker.Controller.SetLifecycleIncarnation(thisProcess, () => Interlocked.Increment(ref asked));
        await broker.Controller.StartAsync(ct);

        RaftLogEntry[] log =
        [
            Noop(index: 1, term: 1),
            BrokerRegistered(index: 2, term: 1, brokerId: 2, incarnation: Guid.NewGuid()),
            BrokerRegistered(index: 3, term: 1, brokerId: 3, incarnation: thisProcess),
        ];
        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(1, 1, 0, 0, log, LeaderCommit: 3), ct)).Success);
        Assert.Equal(0, Volatile.Read(ref asked));

        Assert.True((await broker.Node.HandleAppendEntriesAsync(new AppendEntriesRequest(
            1, 1, 3, 1, [BrokerRegistered(index: 4, term: 1, brokerId: 2, incarnation: thisProcess)], LeaderCommit: 4), ct)).Success);
        Assert.Equal(1, Volatile.Read(ref asked));
    }

    [Fact]
    public async Task TheControllerUnfencesItselfThroughTheMetadataLog()
    {
        // It registers itself when it takes office and sends itself no heartbeat, so its own registration stayed
        // fenced (#320). It has applied the log up to that registration, which is what unfences any broker.
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(NewConfig(brokerId: 5), new SingleNodeRaftTransport(), withMembership: true);
        var unfenced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.Membership.FenceApplied += (brokerId, fenced) =>
        {
            if (brokerId == 5 && !fenced)
                unfenced.TrySetResult();
        };

        await broker.Controller.StartAsync(ct);
        await unfenced.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.True(broker.Controller.IsController);
        Assert.False(broker.Membership.IsKnownFenced(5));
    }

    [Fact]
    public async Task ALoneBrokerIsCaughtUpWithItsOwnRegistrationWhenItTookOffice()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(NewConfig(brokerId: 5), new SingleNodeRaftTransport(), withMembership: true);

        await broker.Controller.StartAsync(ct);
        await broker.Controller.WaitForMetadataCaughtUpAsync(ct);

        Assert.True(broker.Controller.IsController);
        Assert.NotNull(broker.State.GetBroker(5));
        Assert.Equal(MetadataStanding.Current, broker.Controller.MetadataStanding);
    }

    [Fact]
    public async Task TheFirstControllerOfAClusterIsCaughtUpWithTheClusterIdItWrote()
    {
        // The id precedes the controller's own registration in the log, and that is what a broker waits for (#263).
        var ct = TestContext.Current.CancellationToken;
        var config = NewConfig(brokerId: 5);
        var broker = NewBroker(config, new SingleNodeRaftTransport(), withMembership: true);
        var identity = new ClusterIdManager(null, Path.Combine(_root, "id-" + Guid.NewGuid().ToString("N")), NullLogger<ClusterIdManager>.Instance);
        broker.Controller.SetClusterIdentity(identity);

        await broker.Controller.StartAsync(ct);
        await broker.Controller.WaitForMetadataCaughtUpAsync(ct).WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.NotNull(broker.State.ClusterId);
    }

    [Fact]
    public async Task TheOnlyVoterOfADeclaredQuorumElectsItselfThoughItKnowsOfOtherBrokers()
    {
        // One controller and brokers that do not vote. The voter waited for a peer because its cluster nodes named
        // other brokers; none of them is a voter, so it was never told of one and never elected itself (#259).
        var ct = TestContext.Current.CancellationToken;
        var config = NewConfig(brokerId: 5, quorum: "5@localhost:19095");
        config.ClusterNodes = "6:localhost:9093:10093,7:localhost:9094:10094";
        var broker = NewBroker(config, new SingleNodeRaftTransport(), withMembership: true);

        Assert.True(broker.Node.CatchesUpAlone);
        await broker.Controller.StartAsync(ct);
        await broker.Controller.WaitForMetadataCaughtUpAsync(ct).WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.True(broker.Controller.IsController);
    }

    [Fact]
    public async Task ABrokerThatStopsBeforeItCaughtUpTellsWhoeverWaits()
    {
        // A voter of three that is alone: no quorum, no leader, nothing to catch up with.
        var broker = NewBroker(
            NewConfig(brokerId: 2, quorum: "1@localhost:19091,2@localhost:19092,3@localhost:19093"), new UnreachablePeersTransport());
        await broker.Controller.StartAsync(TestContext.Current.CancellationToken);
        var caughtUp = broker.Controller.WaitForMetadataCaughtUpAsync(CancellationToken.None);
        var node = broker.Node.WaitForCaughtUpAsync(CancellationToken.None);
        Assert.False(caughtUp.IsCompleted);

        await broker.Controller.DisposeAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => caughtUp);
        Assert.False(broker.Controller.IsMetadataCaughtUp);

        await broker.Node.DisposeAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => node);
    }

    [Fact]
    public async Task TheTransitionQueueTellsWhenWhatWasQueuedIsCarriedOut()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(NewConfig(brokerId: 5), new SingleNodeRaftTransport());
        broker.State.AddBroker(new BrokerNode { BrokerId = 5, Host = "localhost", Port = 9092 });
        var machine = new MetadataStateMachine(
            NullLogger<MetadataStateMachine>.Instance, broker.State, TestRaftNode.NewMembership(NewConfig(5), broker.State), broker.Transitions);

        machine.Apply(TopicCreated(index: 1, term: 1, "orders", replicas: [5]));
        machine.Apply(ConfigChanged(index: 2, term: 1, "orders", "retention.ms", "5000"));
        await broker.Transitions.WhenCarriedOutAsync(ct);

        Assert.True(broker.Replicas.IsLeader(new() { Topic = "orders", Partition = 0 }));
        Assert.Equal("5000", broker.Logs.GetTopicMetadata("orders")!.Config["retention.ms"]);

        // A queue that stopped carries nothing out any more, and says so.
        _disposables.Remove(broker.Transitions);
        await broker.Transitions.DisposeAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => broker.Transitions.WhenCarriedOutAsync(ct));
    }

    [Fact]
    public async Task PartitionsAddedGivesTheTopicItsNewPartitionsWithTheirReplicas()
    {
        // One entry carries the new count and the replicas of each new partition (#321): a broker that applies it
        // knows the partitions, leads those it is given, and no partition up to the count is left unassigned.
        var ct = TestContext.Current.CancellationToken;
        var broker = NewBroker(NewConfig(brokerId: 5), new SingleNodeRaftTransport());
        broker.State.AddBroker(new BrokerNode { BrokerId = 5, Host = "localhost", Port = 9092 });
        var machine = new MetadataStateMachine(
            NullLogger<MetadataStateMachine>.Instance, broker.State, TestRaftNode.NewMembership(NewConfig(5), broker.State), broker.Transitions);
        machine.Apply(TopicCreated(index: 1, term: 1, "orders", replicas: [5]));

        machine.Apply(new RaftLogEntry
        {
            Term = 1,
            Index = 2,
            CommandType = MetadataCommandType.PartitionsAdded,
            Data = JsonSerializer.SerializeToUtf8Bytes(
                new PartitionsAddedCommand("orders", 3, [new PartitionAssignment(1, [5], 1), new PartitionAssignment(2, [6], 1)]),
                ClusteringJsonContext.Default.PartitionsAddedCommand),
        });
        await broker.Transitions.WhenCarriedOutAsync(ct);

        Assert.Equal(3, broker.State.GetTopic("orders")!.PartitionCount);
        Assert.Equal([5], broker.State.ReplicasOf(new() { Topic = "orders", Partition = 1 }));
        Assert.Equal([6], broker.State.ReplicasOf(new() { Topic = "orders", Partition = 2 }));
        Assert.True(broker.Replicas.IsLeader(new() { Topic = "orders", Partition = 1 }));
        Assert.False(broker.Replicas.IsLeader(new() { Topic = "orders", Partition = 2 }));
        // The topic as this broker keeps it for itself has the new count too.
        Assert.Equal(3, broker.Logs.GetTopicMetadata("orders")!.PartitionCount);
    }

    [Fact]
    public async Task TheTransitionQueueStopsOnce()
    {
        // The shipped host stops it in its own cleanup and its service provider stops it again: the second call
        // cancelled a token source the first had disposed (#266).
        var broker = NewBroker(NewConfig(brokerId: 5), new SingleNodeRaftTransport());
        _disposables.Remove(broker.Transitions);

        await broker.Transitions.DisposeAsync();
        await broker.Transitions.DisposeAsync();
    }

    private ClusteringConfig NewConfig(int brokerId, string quorum = "") => new()
    {
        BrokerId = brokerId,
        Host = "localhost",
        Port = 9092,
        ReplicationPort = 10092,
        RebalanceCheckIntervalSeconds = 5,
        RaftElectionTimeoutMinMs = 50,
        RaftElectionTimeoutMaxMs = 100,
        RaftHeartbeatIntervalMs = 25,
        RaftPeerDiscoveryTimeoutSeconds = 0,
        RaftDataDirectory = Path.Combine(_root, "raft-" + Guid.NewGuid().ToString("N")),
        ControllerQuorumVoters = quorum,
    };

    // A node on its own, with a state machine that records what it is given to apply.
    private RaftNode NewNode(ClusteringConfig config, out List<long> applied)
    {
        var recording = new RecordingStateMachine();
        applied = recording.Applied;
        var node = new RaftNode(
            NullLogger<RaftNode>.Instance, config, new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            new UnreachablePeersTransport(), recording);
        _disposables.Add(node);
        return node;
    }

    // A broker's metadata side as a host wires it: node, state machine, transition queue, replica manager, controller.
    private Broker NewBroker(ClusteringConfig config, IRaftTransport transport, bool withMembership = false)
    {
        var state = new ClusterState();
        var logs = new LogManager(Path.Combine(_root, "logs-" + Guid.NewGuid().ToString("N")), new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _logManagers.Add(logs);
        var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, new TcpPeerTransport());
        var transitions = new ReplicationTransitionQueue(replicas, config.BrokerId, NullLogger<ReplicationTransitionQueue>.Instance);
        var membership = TestRaftNode.NewMembership(config, state);
        var node = new RaftNode(
            NullLogger<RaftNode>.Instance, config, new RaftPersistence(NullLogger<RaftPersistence>.Instance, config), transport,
            new MetadataStateMachine(NullLogger<MetadataStateMachine>.Instance, state, membership, transitions));
        var controller = new ClusterController(NullLogger<ClusterController>.Instance, state, replicas, config);
        controller.SetRaftNode(node);
        if (withMembership)
            controller.SetMembership(membership);
        controller.SetReplicationTransitions(transitions);

        // The controller before the node it follows, the queue after both.
        _disposables.Add(controller);
        _disposables.Add(node);
        _disposables.Add(transitions);
        return new Broker(node, controller, state, logs, replicas, transitions, membership);
    }

    private sealed record Broker(
        RaftNode Node, ClusterController Controller, ClusterState State, LogManager Logs, ReplicaManager Replicas,
        ReplicationTransitionQueue Transitions, ClusterMembershipService Membership);

    private static RaftLogEntry Noop(long index, int term) => new()
    {
        Term = term, Index = index, CommandType = MetadataCommandType.Noop, Data = [],
    };

    private static RaftLogEntry BrokerRegistered(long index, int term, int brokerId, Guid incarnation) => new()
    {
        Term = term,
        Index = index,
        CommandType = MetadataCommandType.BrokerRegistered,
        Data = JsonSerializer.SerializeToUtf8Bytes(
            new BrokerRegisteredCommand(brokerId, "localhost", 9092 + brokerId, null, incarnation),
            ClusteringJsonContext.Default.BrokerRegisteredCommand),
    };

    private static RaftLogEntry BrokerFenceChanged(long index, int term, int brokerId, long brokerEpoch, bool fenced) => new()
    {
        Term = term,
        Index = index,
        CommandType = MetadataCommandType.BrokerFenceChanged,
        Data = JsonSerializer.SerializeToUtf8Bytes(
            new BrokerFenceChangedCommand(brokerId, brokerEpoch, fenced), ClusteringJsonContext.Default.BrokerFenceChangedCommand),
    };

    private static RaftLogEntry TopicCreated(long index, int term, string topic, List<int> replicas) => new()
    {
        Term = term,
        Index = index,
        CommandType = MetadataCommandType.TopicCreated,
        Data = JsonSerializer.SerializeToUtf8Bytes(
            new TopicCreatedCommand(topic, Guid.NewGuid(), 1, 1, [], [new PartitionAssignment(0, replicas, 1)]),
            ClusteringJsonContext.Default.TopicCreatedCommand),
    };

    private static RaftLogEntry ConfigChanged(long index, int term, string topic, string name, string value) => new()
    {
        Term = term,
        Index = index,
        CommandType = MetadataCommandType.ConfigChanged,
        Data = JsonSerializer.SerializeToUtf8Bytes(
            new ConfigChangedCommand(topic, new Dictionary<string, string> { [name] = value }, []),
            ClusteringJsonContext.Default.ConfigChangedCommand),
    };

    private sealed class RecordingStateMachine : IRaftStateMachine
    {
        public List<long> Applied { get; } = [];

        public void Apply(RaftLogEntry entry) => Applied.Add(entry.Index);

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }

    /// <summary>The other voters of a quorum, none of them running: every request to them fails.</summary>
    private sealed class UnreachablePeersTransport : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [1, 3];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(false);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => Task.FromException<PreVoteResponse>(new RaftTransportException("not running"));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => Task.FromException<RequestVoteResponse>(new RaftTransportException("not running"));

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
            => Task.FromException<AppendEntriesResponse>(new RaftTransportException("not running"));
    }
}
