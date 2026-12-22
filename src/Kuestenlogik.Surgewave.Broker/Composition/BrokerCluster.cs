using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Reassignment;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>
/// The broker's part in its cluster: wires the controller, the metadata log, the replication and the failure detection
/// to each other, and starts and stops them in the order they need.
/// </summary>
/// <remarks>
/// The parts know each other in circles — the controller hears of failures from the detector, which reads the cluster
/// state the controller writes — so what the constructors cannot take is handed over here, once, for every host.
/// </remarks>
public sealed class BrokerCluster : IAsyncDisposable
{
    private readonly HeartbeatManager _heartbeats;
    private readonly BrokerLifecycleLoop _lifecycle;
    private readonly BrokerSessionSweeper _sessions;
#pragma warning disable CA2213 // The services own these and dispose them; BrokerEngine stops them, each in its turn
    private readonly RaftTransport _raftTransport;
    private readonly ReplicationTransitionQueue _transitions;
    private readonly ReplicationServer _replicationServer;
    private readonly ReplicaManager _replicas;
    private readonly PartitionReassignmentManager _reassignments;
    private readonly ReassignmentExecutor _reassignmentPlans;
#pragma warning restore CA2213

    /// <summary>Wires the parts <see cref="SurgewaveBrokerServices.AddSurgewaveBroker"/> registered; starts nothing.</summary>
    public BrokerCluster(IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(services);

        var clusteringConfig = services.GetRequiredService<ClusteringConfig>();
        var logManager = services.GetRequiredService<LogManager>();
        var connections = services.GetRequiredService<ConnectionPool>();
        var identity = services.GetRequiredService<ClusterIdManager>();
        var membership = services.GetRequiredService<ClusterMembershipService>();
        var leadership = services.GetRequiredService<IPartitionLeadership>();
        var commitGate = services.GetRequiredService<IPartitionCommitGate>();
        var shareGroups = services.GetRequiredService<ShareGroupCoordinator>();
        State = services.GetRequiredService<ClusterState>();
        Controller = services.GetRequiredService<ClusterController>();
        MetadataLog = services.GetRequiredService<RaftNode>();
        _raftTransport = services.GetRequiredService<RaftTransport>();
        _transitions = services.GetRequiredService<ReplicationTransitionQueue>();
        _replicationServer = services.GetRequiredService<ReplicationServer>();
        _replicas = services.GetRequiredService<ReplicaManager>();
        _reassignments = services.GetRequiredService<PartitionReassignmentManager>();
        _reassignmentPlans = services.GetRequiredService<ReassignmentExecutor>();

        Controller.SetClusterIdentity(identity);

        // The failure detector (#121). Without it no ISR is shrunk for a broker that died, no leader is elected away
        // from it and no dead controller is replaced. The native lifecycle loop below cannot stand in for it: it runs
        // from the brokers to the controller only, so it never sees the controller's own death.
        _heartbeats = new HeartbeatManager(services.GetRequiredService<ILogger<HeartbeatManager>>(), State, clusteringConfig);
        Controller.SetHeartbeatManager(_heartbeats);
        _replicationServer.SetHeartbeatManager(_heartbeats);

        // The controller epoch starts from the highest one this broker has seen, and every advance is persisted, so a
        // restarted broker is elected strictly above every reign it knew (#72). Broker epochs do not ride on this: they
        // are indices of the metadata log (#171).
        var controllerEpochs = new ControllerEpochStore(
            clusteringConfig.DataDirectory, services.GetRequiredService<ILogger<ControllerEpochStore>>());
        State.PrimeControllerEpochFloor(controllerEpochs.Load());
        State.OnControllerEpochAdvanced = controllerEpochs.Save;

        // How this broker asks the controller. Where it is the controller itself, its own ISR report goes into the
        // metadata log and not onto the wire (#176).
        var controllerClient = services.GetRequiredService<NativeControllerClient>();
        controllerClient.SetIsrUpdateApplier(Controller);
        Controller.SetControlledShutdownRequester(controllerClient);
        Controller.SetTopicCreationRequester(controllerClient);
        Controller.SetGroupConfigRequester(controllerClient);
        Controller.SetQuorumRequester(controllerClient);
        Controller.SetTopicConfigRequester(controllerClient);
        Controller.SetLeaderElectionRequester(controllerClient);
        // A broker's heartbeat reports a failed log directory; the controller moves the partitions off it (#162).
        Controller.SetMembership(membership);

        // A group's configs are in the metadata log, changed through the controller and read by every broker (#228).
        shareGroups.SetGroupConfigStore(new ClusterGroupConfigStore(State, Controller));
        // A share group's dead letters go to the leaders of its dead letter topic's partitions (#193).
        var deadLetters = new LocalDeadLetterAppender(logManager, leadership, commitGate);
        shareGroups.SetDeadLetterAppenders(leadership, deadLetters, new NativeDeadLetterAppender(
            connections, State, clusteringConfig.BrokerId, services.GetRequiredService<ILogger<NativeDeadLetterAppender>>()));

        // What the other brokers ask of this one over the replication port (#60): the control plane, registration and
        // heartbeats, transaction markers, share state. It needs no Kafka protocol; fetches and the metadata log's own
        // requests are below the native opcodes and pass it by.
        var transactions = services.GetRequiredService<TransactionCoordinator>();
        _replicationServer.SetNativeInterBrokerServer(new NativeInterBrokerServer(
            services.GetRequiredService<ILogger<NativeInterBrokerServer>>(),
            new ClusterStateInterBrokerService(
                services.GetRequiredService<ILogger<ClusterStateInterBrokerService>>(),
                State, _replicas, logManager, clusteringConfig.BrokerId,
                isrUpdateApplier: Controller,
                membership: membership,
                markerSink: services.GetService<ITransactionMarkerSink>(),
                registrationCoordinator: services.GetRequiredService<BrokerRegistrationCoordinator>(),
                shutdownCoordinator: Controller,
                topicCreator: Controller,
                groupConfigs: Controller,
                topicConfigs: Controller,
                quorum: Controller,
                leaderElector: Controller,
                transactionVerifier: transactions,
                commitGate: commitGate,
                shareState: services.GetRequiredService<ShareStateStore>(),
                deadLetters: deadLetters)));

        // How this broker joins: it registers with the controller and sends it heartbeats. Idle on the controller.
        _lifecycle = new BrokerLifecycleLoop(
            new NativeBrokerLifecycleClient(
                connections, State, clusteringConfig, services.GetRequiredService<ILogger<NativeBrokerLifecycleClient>>()),
            clusteringConfig,
            services.GetRequiredService<ILogger<BrokerLifecycleLoop>>(),
            // What this broker has consumed of the metadata log; the controller unfences it by that (#316).
            metadataPosition: () => MetadataLog.LastAppliedIndex,
            offlineLogDirs: () => logManager.OfflineLogDirectoryIds,
            clusterIdentity: identity,
            directoryId: () => logManager.LogDirectory.Id,
            membership: membership);
        // The registration this loop makes is this process's own: the startup handshake waits for it (#271).
        Controller.SetLifecycleIncarnation(_lifecycle.IncarnationId, _lifecycle.RequestHeartbeat);
        Controller.SetLocalDirectoryId(logManager.LogDirectory.Id);
        // The controller hears of a failed log directory with a heartbeat sent at once, not after the interval (#162).
        logManager.LogDirectory.WentOffline += _ => _lifecycle.RequestHeartbeat();

        // What notices that a broker has gone silent (#123, #325); it decides only while this broker is the controller.
        _sessions = new BrokerSessionSweeper(
            membership,
            TimeSpan.FromMilliseconds(clusteringConfig.NativeSessionTimeoutMs),
            services.GetRequiredService<ILogger<BrokerSessionSweeper>>());

        // The controller's office is the metadata log's leadership, and caught up includes acting on the log: leading
        // and following the partitions it gives this broker (#250).
        _replicationServer.SetRaftNode(MetadataLog);
        Controller.SetRaftNode(MetadataLog);
        Controller.SetReplicationTransitions(_transitions);

        // What this broker knows of its cluster, for the answers that describe it (#272).
        View = new ClusterView(
            State, clusteringConfig.BrokerId, _heartbeats.IsBrokerAlive, () => MetadataLog.CurrentTerm,
            new NativeLeaderOffsets(
                connections, State, clusteringConfig.BrokerId, services.GetRequiredService<ILogger<NativeLeaderOffsets>>()),
            Controller.IsFencedBroker);
    }

    /// <summary>The cluster as the metadata log has it.</summary>
    public ClusterState State { get; }

    /// <summary>This broker's controller, in office or not.</summary>
    public ClusterController Controller { get; }

    /// <summary>This broker's node of the metadata log.</summary>
    public RaftNode MetadataLog { get; }

    /// <summary>What this broker knows of its cluster.</summary>
    public ClusterView View { get; }

    /// <summary>The health of the other brokers, as this broker's failure detector sees it.</summary>
    public IReadOnlyDictionary<int, BrokerHealthState> PeerHealth => _heartbeats.AllBrokerHealth;

    /// <summary>Completes at the next change of <see cref="PeerHealth"/>.</summary>
    public Task PeerHealthChanged => _heartbeats.HealthChanged;

    /// <summary>
    /// Starts the parts in the order a node of the metadata log needs (#270, #275): it reads the term, the vote and the
    /// log it persisted, then the replication port opens, then the node looks for its peers and starts its elections.
    /// A request that reaches the port is so answered from what the node persisted, and the peers find the port open
    /// when they look for this broker.
    /// </summary>
    /// <remarks>Waits for no other broker; see <see cref="ClusterController.WaitForMetadataCaughtUpAsync"/>.</remarks>
    /// <param name="stopping">Cancelled once the broker has handed over its partitions, not when it begins to: the controller ends with it.</param>
    public async Task StartAsync(CancellationToken stopping)
    {
        await Controller.LoadAsync(stopping).ConfigureAwait(false);
        await _replicationServer.StartAsync(stopping).ConfigureAwait(false);
        await Controller.StartAsync(stopping).ConfigureAwait(false);
        await _replicas.StartAsync(stopping).ConfigureAwait(false);
        // After the controller, so that the health map starts from a state that knows the configured peers.
        await _heartbeats.StartAsync(stopping).ConfigureAwait(false);
        await _lifecycle.StartAsync(stopping).ConfigureAwait(false);
        _sessions.Start();
        await _reassignments.StartAsync(stopping).ConfigureAwait(false);
        await _reassignmentPlans.StartAsync(stopping).ConfigureAwait(false);
    }

    /// <summary>
    /// Ends what watches the other brokers, reports to them and moves partitions between them: a broker on its way out
    /// does none of it. The controller and the metadata log go on, for the hand-over of its partitions.
    /// </summary>
    public async ValueTask StopWatchingAsync()
    {
        await _reassignmentPlans.DisposeAsync().ConfigureAwait(false);
        await _reassignments.DisposeAsync().ConfigureAwait(false);
        await _sessions.DisposeAsync().ConfigureAwait(false);
        await _heartbeats.DisposeAsync().ConfigureAwait(false);
        await _lifecycle.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// What stops after the client listener. The metadata log is closed before those that write to it, so they write
    /// nothing into the next start's log.
    /// </summary>
    internal IReadOnlyList<IAsyncDisposable> AfterTheListener =>
        [MetadataLog, _raftTransport, _replicationServer, _transitions, _replicas, Controller];

    /// <inheritdoc />
    public ValueTask DisposeAsync() => StopWatchingAsync();
}
