using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;
using Kuestenlogik.Surgewave.Broker.Lifecycle;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Broker.StreamsGroups;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Coordination.ShareGroups;
using Kuestenlogik.Surgewave.Coordination.Streams;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Observability;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>The coordinators of the groups, the share partitions and the transactions, and the logs their state is in.</summary>
public static partial class SurgewaveBrokerServices
{
    private static void AddCoordinators(IServiceCollection services, bool clustered)
    {
        // On its own the broker coordinates every group, at the address it is reached at.
        if (!clustered)
        {
            services.AddSingleton<ICoordinatorLocator>(sp =>
            {
                var config = sp.GetRequiredService<BrokerConfig>();
                return new LocalCoordinatorLocator(config.BrokerId, () => config.Host, () => config.Port);
            });
        }

        // #333 — the produce path of those that are handed a payload and not a record batch (MQTT, AMQP, WebSocket, gRPC, REST,
        // GraphQL), with what the other produce paths are told: who leads a partition and whether a topic is created on first
        // use. A client of theirs knows no leaders, so a record for a partition led elsewhere is handed on (#335).
        services.AddSingleton<IPayloadProducer>(sp =>
        {
            var brokerConfig = sp.GetRequiredService<BrokerConfig>();
            var leadership = sp.GetService<IPartitionLeadership>();
            return new PayloadProducer(
                sp.GetRequiredService<LogManager>(),
                new PayloadProducerOptions
                {
                    AutoCreateTopics = brokerConfig.AutoCreateTopics,
                    DefaultNumPartitions = brokerConfig.DefaultNumPartitions,
                    DefaultReplicationFactor = brokerConfig.DefaultReplicationFactor,
                    IsNotLedHere = leadership is null ? null : leadership.IsNotLedHere,
                    AppendAtLeader = sp.GetService<IPartitionLeaders>() is { } leaders ? leaders.AppendAtLeaderAsync : null,
                },
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetService<TimeProvider>());
        });

        // Group offsets live in __consumer_offsets (#205): this broker serves the groups of the partitions it leads, loaded
        // when it takes a partition over, and answers a commit once the in-sync replicas have it.
        services.AddSingleton(sp =>
        {
            var store = new OffsetStore(
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetRequiredService<BrokerConfig>().OffsetsTopicNumPartitions,
                sp.GetRequiredService<ILogger<OffsetStore>>());
            if (clustered)
            {
                store.FollowLeadershipOf(
                    sp.GetRequiredService<ReplicaManager>(),
                    sp.GetRequiredService<IPartitionCommitGate>());
            }

            return store;
        });

        // The share coordinators: share partitions' state in __share_group_state, kept by its partitions' leaders (#228).
        services.AddSingleton(sp =>
        {
            var store = new ShareStateStore(
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetRequiredService<BrokerConfig>().ShareStateTopicNumPartitions,
                sp.GetRequiredService<ILogger<ShareStateStore>>());
            if (clustered)
            {
                store.FollowLeadershipOf(
                    sp.GetRequiredService<ReplicaManager>(),
                    sp.GetRequiredService<IPartitionCommitGate>());
            }

            return store;
        });

        // A partition leader asks its own share coordinator, or the broker that coordinates the key.
        services.AddSingleton(sp =>
        {
            var persister = new RoutingShareStatePersister(
                sp.GetRequiredService<ShareStateStore>());
            if (clustered)
            {
                persister.SetRemote(new NativeShareStatePersister(
                    sp.GetRequiredService<ConnectionPool>(),
                    sp.GetRequiredService<ClusterState>(),
                    sp.GetRequiredService<ClusteringConfig>().BrokerId,
                    sp.GetRequiredService<ILogger<NativeShareStatePersister>>()));
            }

            return persister;
        });

        // Share group state lives in __consumer_offsets with the group's offsets (#219).
        // A share partition is served by the partition's leader (#228).
        services.AddSingleton(sp =>
        {
            var coordinator = new ShareGroupCoordinator(
                sp.GetRequiredService<ILogger<ShareGroupCoordinator>>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<OffsetStore>(),
                ShareGroupDefaults.From(sp.GetRequiredService<BrokerConfig>()),
                shareState: sp.GetRequiredService<RoutingShareStatePersister>());
            coordinator.SetPartitionLeadership(sp.GetService<IPartitionLeadership>());
            return coordinator;
        });

        // Neutral contract (#59) resolves to the same singleton so the Kafka adapter (ShareGroupApiHandler)
        // depends only on Coordination, not the broker-internal coordinator type.
        services.AddSingleton<IShareGroupCoordinator>(
            sp => sp.GetRequiredService<ShareGroupCoordinator>());

        // A group's configs (KIP-1240, KIP-1191) are described and changed over the Kafka wire (#193).
        services.AddSingleton<IShareGroupConfigStore>(
            sp => sp.GetRequiredService<ShareGroupCoordinator>());

        // KIP-848 group state lives in __consumer_offsets with the group's offsets (#219).
        services.AddSingleton(sp => new ConsumerGroupV2Coordinator(
            sp.GetRequiredService<ILogger<ConsumerGroupV2Coordinator>>(),
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<OffsetStore>()));

        // Neutral contract (#59) resolves to the same singleton so the Kafka adapter depends only on Coordination.
        services.AddSingleton<IConsumerGroupV2Coordinator>(
            sp => sp.GetRequiredService<ConsumerGroupV2Coordinator>());

        services.AddSingleton(sp => new ConsumerGroupCoordinator(
            sp.GetRequiredService<ILogger<ConsumerGroupCoordinator>>(),
            sp.GetRequiredService<OffsetStore>(),
            sp.GetRequiredService<LogManager>(),
            aclAuthorizer: null,
            observability: sp.GetService<SurgewaveBrokerObservability>(),
            v2Coordinator: sp.GetRequiredService<IConsumerGroupV2Coordinator>(),
            streamsCoordinator: sp.GetRequiredService<IStreamsGroupCoordinator>())
        {
            InitialRebalanceDelay = TimeSpan.FromMilliseconds(sp.GetRequiredService<BrokerConfig>().GroupInitialRebalanceDelayMs),
        });

        // Neutral contract (#59) resolves to the same singleton so the Kafka adapter (ConsumerGroupApiHandler)
        // depends only on Coordination, not the broker-internal coordinator type.
        services.AddSingleton<IConsumerGroupCoordinator>(
            sp => sp.GetRequiredService<ConsumerGroupCoordinator>());

        services.AddSingleton(sp => new StreamsGroupCoordinator(
            sp.GetRequiredService<ILogger<StreamsGroupCoordinator>>(),
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<OffsetStore>(),
            StreamsGroupSettings.From(sp.GetRequiredService<BrokerConfig>())));

        // Neutral contract (#59) resolves to the same singleton so the Kafka adapter (StreamsGroupApiHandler)
        // depends only on Coordination, not the broker-internal coordinator type.
        services.AddSingleton<IStreamsGroupCoordinator>(
            sp => sp.GetRequiredService<StreamsGroupCoordinator>());

        services.AddSingleton(sp =>
        {
            var coordinator = new NativeGroupCoordinator(
                sp.GetRequiredService<ILogger<NativeGroupCoordinator>>(),
                sp.GetRequiredService<OffsetStore>());
            coordinator.SetCoordinatorLocator(
                sp.GetRequiredService<ICoordinatorLocator>());
            return coordinator;
        });

        services.AddSingleton(sp =>
        {
            var config = sp.GetRequiredService<BrokerConfig>();
            return new ProducerStateManager(new ProducerIdBlocks(config.BrokerId, config.DataDirectory));
        });

        services.AddSingleton(sp => new TransactionIndex(sp.GetRequiredService<LogManager>()));

        // #335 — the queue view and the AMQP and WebSocket adapters hand out committed records alone.
        services.AddSingleton<ITransactionOutcomes>(sp => sp.GetRequiredService<TransactionIndex>());

        // Transaction state lives in __transaction_state (#197): this broker coordinates the transactional ids of the
        // partitions it leads, read when it takes a partition over.
        services.AddSingleton(sp => new TransactionStateLog(
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<RecordBatchSerializer>(),
            sp.GetRequiredService<BrokerConfig>().TransactionStateLogNumPartitions,
            sp.GetRequiredService<ILogger<TransactionStateLog>>()));

        services.AddSingleton(sp =>
        {
            var coordinator = new TransactionCoordinator(
                sp.GetRequiredService<ProducerStateManager>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<TransactionIndex>(),
                sp.GetRequiredService<OffsetStore>(),
                sp.GetRequiredService<TransactionStateLog>(),
                sp.GetRequiredService<ILogger<TransactionCoordinator>>());
            if (clustered)
            {
                // Followed only once the coordinator is attached, so no partition is read before it can take the transactions.
                sp.GetRequiredService<TransactionStateLog>().FollowLeadershipOf(
                    sp.GetRequiredService<ReplicaManager>(),
                    sp.GetRequiredService<IPartitionCommitGate>());
                // Markers go to the partitions' leaders through the gated (native / Kafka-wire) replicator, the unkeyed
                // ITransactionMarkerReplicator, and a partition this broker leads is verified with the id's coordinator
                // (#197).
                coordinator.JoinCluster(
                    sp.GetService<ITransactionMarkerReplicator>(),
                    sp.GetRequiredService<IPartitionCommitGate>(),
                    new NativeTransactionVerifier(
                        sp.GetRequiredService<ConnectionPool>(),
                        sp.GetRequiredService<ClusterState>(),
                        sp.GetRequiredService<ClusteringConfig>().BrokerId,
                        sp.GetRequiredService<ILogger<NativeTransactionVerifier>>()));
            }

            return coordinator;
        });

        // Neutral contract (#59) resolves to the same singleton so the Kafka adapter (TransactionApiHandler)
        // depends only on Coordination, not the broker-internal coordinator type.
        services.AddSingleton<ITransactionCoordinator>(
            sp => sp.GetRequiredService<TransactionCoordinator>());

        // A member that dies as the last of its group is removed all the same.
        services.AddSingleton(sp => new GroupCoordinatorSweepService(
            sp.GetRequiredService<ConsumerGroupV2Coordinator>(),
            sp.GetRequiredService<ShareGroupCoordinator>(),
            sp.GetRequiredService<StreamsGroupCoordinator>(),
            sp.GetRequiredService<ILogger<GroupCoordinatorSweepService>>()));
    }
}
