using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Reassignment;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>What makes the broker a member of a cluster: the metadata log, the controller and the replication.</summary>
public static partial class SurgewaveBrokerServices
{
    private static void AddCluster(IServiceCollection services)
    {
        // #60 Inc6b — the shared cluster-membership authority (broker registration epochs + fencing),
        // driven by the native inter-broker receive server and the native lifecycle loop.
        // With the configured dwell: left to the container, a fenced broker was unfenced by its next heartbeat whatever
        // the configuration said (#325).
        services.AddSingleton(sp => new ClusterMembershipService(
            sp.GetRequiredService<ClusterIdManager>(), sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ILogger<ClusterMembershipService>>(),
            minFencedDwell: TimeSpan.FromMilliseconds(sp.GetRequiredService<ClusteringConfig>().NativeMinFencedDwellMs)));

        // Controller client (and its connection pool) for pushing LeaderAndIsr to
        // brokers and — as the leader-side IIsrChangeNotifier — reporting ISR changes
        // back to the controller (#69). Registered before ReplicaManager resolves it;
        // ControllerClient has no ReplicaManager/ClusterController dependency, so there
        // is no DI cycle (IPeerTransport -> ConnectionPool -> ControllerClient ->
        // ReplicaManager -> ClusterController).
        services.AddSingleton(sp => new ConnectionPool(
            sp.GetRequiredService<ILogger<ConnectionPool>>(),
            sp.GetRequiredService<IPeerTransport>()));

        // #60 Inc5: the unkeyed IIsrChangeNotifier is the finalized-level gate — it routes a partition
        // leader's ISR report to the native SRWV client once the whole cluster advertises the native
        // inter-broker protocol, and falls back to the Kafka plugin's wire client (registered KEYED under
        // GatedControllerReplicaRpc.WireFallbackServiceKey) until then. A broker without the Kafka plugin
        // has no fallback while the cluster is pinned to the Kafka wire (plugin-free join completes with
        // native registration, Inc6).
        services.AddSingleton(sp => new NativeControllerClient(
            sp.GetRequiredService<ConnectionPool>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<ILogger<NativeControllerClient>>()));

        services.AddSingleton<IIsrChangeNotifier>(sp => KafkaListenerAsksForRights(sp)
            ? sp.GetRequiredService<NativeControllerClient>()
            : new GatedControllerReplicaRpc(
                sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<NativeControllerClient>(),
                sp.GetKeyedService<IIsrChangeNotifier>(GatedControllerReplicaRpc.WireFallbackServiceKey),
                sp.GetRequiredService<ILogger<GatedControllerReplicaRpc>>()));

        // #60 Inc7: transaction-marker replication follows the same gate — native SRWV once the cluster is
        // finalized to native, else the Kafka plugin's wire replicator (registered KEYED as the fallback).
        services.AddSingleton(sp => new NativeTransactionMarkerReplicator(
            sp.GetRequiredService<ConnectionPool>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusteringConfig>().BrokerId,
            sp.GetRequiredService<ILogger<NativeTransactionMarkerReplicator>>()));

        services.AddSingleton<ITransactionMarkerReplicator>(sp => KafkaListenerAsksForRights(sp)
            ? sp.GetRequiredService<NativeTransactionMarkerReplicator>()
            : new GatedTransactionMarkerReplicator(
                sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<NativeTransactionMarkerReplicator>(),
                sp.GetKeyedService<ITransactionMarkerReplicator>(GatedTransactionMarkerReplicator.WireFallbackServiceKey),
                sp.GetRequiredService<ILogger<GatedTransactionMarkerReplicator>>()));

        // The Kafka wire goes to the clients' listener, where a broker is a client nobody knows: with SASL or ACLs the
        // others refuse it there. The replication listener takes the native frames whatever the cluster is finalized to.
        static bool KafkaListenerAsksForRights(IServiceProvider sp)
            => sp.GetRequiredService<BrokerConfig>().Security is { AclEnabled: true } or { SaslEnabled: true, AllowAnonymous: false };

        services.AddSingleton(sp => new ReplicaManager(
            sp.GetRequiredService<ILogger<ReplicaManager>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<IPeerTransport>(),
            sp.GetRequiredService<BrokerMetrics>(),
            sp.GetService<IIsrChangeNotifier>())
        {
            // Asked each time, as both can change while the broker runs.
            ReplicaLagTimeMax = () => TimeSpan.FromMilliseconds(sp.GetRequiredService<BrokerConfig>().ReplicaLagTimeMaxMs),
            ReplicaLagMaxMessages = () => sp.GetRequiredService<BrokerConfig>().ReplicaLagMaxMessages,
        });

        // #164, #227 — who leads a partition, for the produce paths of both protocols: the Kafka plugin resolves it, and the
        // native handler is given it below.
        services.AddSingleton<IPartitionLeadership>(sp =>
            new ClusterStatePartitionLeadership(sp.GetRequiredService<ClusterState>(), sp.GetRequiredService<ClusteringConfig>().BrokerId));

        // #122 — the durability gate behind acks=all, registered through the neutral Core contract so the
        // Kafka plugin can resolve it without an edge to Clustering.
        services.AddSingleton<IPartitionCommitGate>(sp =>
            new ReplicaCommitGate(sp.GetRequiredService<ClusterState>(), sp.GetRequiredService<ReplicaManager>()));

        // #171 — registration goes through the metadata log, over either wire, so a broker gets the same
        // epoch either way: the committed index of its own registration entry. Registered in DI rather than
        // built post-build because the Kafka plugin's membership handler resolves it too.
        services.AddSingleton(sp => new BrokerRegistrationCoordinator(
            sp.GetRequiredService<ClusterMembershipService>(),
            sp.GetRequiredService<ClusterController>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusteringConfig>().BrokerId,
            sp.GetRequiredService<ILogger<BrokerRegistrationCoordinator>>()));

        services.AddSingleton<IPartitionLeaders>(sp => new ClusterPartitionLeaders(
            sp.GetRequiredService<ClusteringConfig>().BrokerId,
            sp.GetRequiredService<IPartitionLeadership>(),
            new NativeRecordForwarder(
                sp.GetRequiredService<ConnectionPool>(), sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<ClusteringConfig>().BrokerId,
                sp.GetRequiredService<ILogger<NativeRecordForwarder>>())));

        services.AddSingleton(sp =>
        {
            var controller = new ClusterController(
                sp.GetRequiredService<ILogger<ClusterController>>(),
                sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<ReplicaManager>(),
                sp.GetRequiredService<ClusteringConfig>());
            var logManager = sp.GetRequiredService<LogManager>();
            // Every topic and every topic config change goes through the controller into the metadata log, whatever the entry
            // point (#214, #119).
            var topics = new MetadataLogTopics(
                controller, controller, sp.GetRequiredService<ClusterState>(), logManager, sp.GetRequiredService<ClusteringConfig>().BrokerId,
                controller.IsFencedBroker);
            logManager.RouteTopicCreation(topics);
            logManager.RouteTopicConfigChanges(topics);
            // The broker's own records go to the leaders of their partitions (#233).
            logManager.RouteAppends(sp.GetRequiredService<IPartitionLeaders>());
            return controller;
        });

        services.AddSingleton(sp => new ReplicationServer(
            sp.GetRequiredService<ILogger<ReplicationServer>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<ReplicaManager>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<IPeerTransport>()));

        services.AddSingleton(sp => new ReassignmentPlanner(
            sp.GetRequiredService<ClusterController>().IsFencedBroker));

        services.AddSingleton(sp =>
        {
            var c = sp.GetRequiredService<BrokerConfig>();
            return new ReassignmentConfig
            {
                DefaultThrottleRateBytesPerSec = (int)c.ReassignmentThrottleBytesPerSec,
                MaxConcurrentReassignments = c.ReassignmentMaxConcurrent
            };
        });

        services.AddSingleton(sp => new PartitionReassignmentManager(
            sp.GetRequiredService<ILogger<PartitionReassignmentManager>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusterController>(),
            sp.GetRequiredService<ReplicaManager>(),
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<ClusteringConfig>()));

        services.AddSingleton(sp => new ReassignmentExecutor(
            sp.GetRequiredService<ILogger<ReassignmentExecutor>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<PartitionReassignmentManager>(),
            sp.GetRequiredService<ReassignmentPlanner>(),
            sp.GetRequiredService<ReassignmentConfig>()));

        services.AddSingleton<ICoordinatorLocator>(sp => new ClusterCoordinatorLocator(sp.GetRequiredService<ClusterState>()));

        // The metadata log (#163): in a cluster there is no broker without one. The Kafka handlers resolve the same node
        // BrokerCluster wires to the controller and the replication port.
        services.AddSingleton(sp => new RaftPersistence(
            sp.GetRequiredService<ILogger<RaftPersistence>>(),
            sp.GetRequiredService<ClusteringConfig>()));
        services.AddSingleton(sp => new RaftTransport(
            sp.GetRequiredService<ILogger<RaftTransport>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<IPeerTransport>()));
        // A committed assignment or leader change becomes a local leader or follower through this queue (#165, #176).
        // The host built the state machine without it, so a broker never acted on the log: after a restart the
        // replayed topics stood in the cluster state with no partition behind them (#212).
        services.AddSingleton(sp => new ReplicationTransitionQueue(
            sp.GetRequiredService<ReplicaManager>(),
            sp.GetRequiredService<ClusteringConfig>().BrokerId,
            sp.GetRequiredService<ILogger<ReplicationTransitionQueue>>()));
        services.AddSingleton(sp => new MetadataStateMachine(
            sp.GetRequiredService<ILogger<MetadataStateMachine>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusterMembershipService>(),
            sp.GetRequiredService<ReplicationTransitionQueue>()));
        services.AddSingleton(sp => new RaftNode(
            sp.GetRequiredService<ILogger<RaftNode>>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<RaftPersistence>(),
            sp.GetRequiredService<RaftTransport>(),
            sp.GetRequiredService<MetadataStateMachine>()));

        services.AddSingleton<BrokerCluster>();
    }
}
