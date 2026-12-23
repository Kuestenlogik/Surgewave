using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.KeyValue;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Broker.Telemetry;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Monitoring;
using Kuestenlogik.Surgewave.Core.Queue;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Schema.Registry;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>
/// The composition root of the broker (#206): the one place where its parts are registered, for the broker application
/// and for the runtime a program embeds alike.
/// </summary>
/// <remarks>
/// The host registers what differs between hosts first: its <see cref="BrokerConfig"/>, the storage engine as
/// <see cref="ILogSegmentFactory"/>, logging, the transport to the other brokers as <see cref="IPeerTransport"/> where
/// the broker is in a cluster, and the protocols, each as an <see cref="IConnectionHandler"/>. It resolves
/// <see cref="BrokerEngine"/> then, which starts and stops the parts in their order.
/// </remarks>
public static partial class SurgewaveBrokerServices
{
    /// <summary>Registers every part of the broker.</summary>
    /// <param name="services">The host's services.</param>
    /// <param name="features">The configuration as it is before the services are built: which optional parts are on.</param>
    /// <param name="composition">What the host decides; the broker application's choices when null.</param>
    public static IServiceCollection AddSurgewaveBroker(
        this IServiceCollection services, BrokerConfig features, BrokerComposition? composition = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(features);
        composition ??= new BrokerComposition();

        AddLogs(services, composition);
        if (composition.Clustered)
            AddCluster(services);
        AddCoordinators(services, composition.Clustered);
        AddFeatures(services, features);
        AddContracts(services);
        AddListener(services);
        return services;
    }

    private static void AddLogs(IServiceCollection services, BrokerComposition composition)
    {
        // Shared log manager for both protocols
        services.AddSingleton(sp =>
        {
            var config = sp.GetRequiredService<BrokerConfig>();
            var segmentFactory = sp.GetRequiredService<ILogSegmentFactory>();
            var retentionPolicy = new RetentionPolicy
            {
                RetentionHours = config.LogRetentionHours,
                RetentionBytes = config.LogRetentionBytes
            };
            // The metadata log is the source of truth for topics (#163 step 3), so nothing is
            // persisted alongside it. A second store would be a second answer to the same question.
            return new LogManager(config.DataDirectory, segmentFactory, retentionPolicy: retentionPolicy, persistTopicsToFile: false)
            {
                MaxMessageBytes = () => config.MessageMaxBytes,
            };
        });

        services.AddSingleton<BrokerMetrics>();
        services.AddSingleton<ClusterState>();
        // Singleton, because it persists cluster.id to disk: two instances would race on the same file. The id every
        // client is told (#203) is read from it, a configured id that is not the persisted one stops the start here.
        services.AddSingleton(sp =>
        {
            var identity = new ClusterIdManager(
                sp.GetRequiredService<ClusteringConfig>(), sp.GetRequiredService<ILogger<ClusterIdManager>>());
            sp.GetRequiredService<BrokerConfig>().UseClusterIdentity(() => identity.ClusterId);
            return identity;
        });

        services.AddSingleton(sp => new DynamicBrokerConfig(
            sp.GetRequiredService<BrokerConfig>(),
            sp.GetRequiredService<ILogger<DynamicBrokerConfig>>()));

        // Clustering + reassignment chain — registered as DI factory singletons so they
        // resolve lazily (after app.Build) and IBrokerPlugin.Configure() can depend on them.
        services.AddSingleton(sp =>
        {
            var c = sp.GetRequiredService<BrokerConfig>();
            // The other brokers are told the address the clients are, whichever of the listener and this is made first.
            c.AdvertiseLoopbackByAddress();
            return ClusteringConfig.Create(
                brokerId: c.BrokerId, host: c.Host, port: c.Port, rack: c.Rack,
                clusterId: c.ClusterId, dataDirectory: c.DataDirectory,
                clusterNodes: c.ClusterNodes, replicationPort: c.ReplicationPort,
                minInSyncReplicas: c.MinInSyncReplicas,
                replicaFetchWaitMaxMs: c.ReplicaFetchWaitMaxMs, replicaFetchMaxBytes: c.ReplicaFetchMaxBytes,
                allowAutoLeaderRebalance: c.AllowAutoLeaderRebalance,
                leaderImbalanceCheckIntervalSeconds: c.LeaderImbalanceCheckIntervalSeconds,
                controlledShutdownMaxRetries: c.ControlledShutdownMaxRetries,
                heartbeatIntervalMs: c.HeartbeatIntervalMs,
                heartbeatTimeoutMs: c.HeartbeatTimeoutMs,
                maxHeartbeatFailures: c.MaxHeartbeatFailures,
                raftDataDirectory: c.RaftDataDirectory,
                raftElectionTimeoutMinMs: c.RaftElectionTimeoutMinMs,
                raftElectionTimeoutMaxMs: c.RaftElectionTimeoutMaxMs,
                raftHeartbeatIntervalMs: c.RaftHeartbeatIntervalMs,
                raftPeerDiscoveryTimeoutSeconds: c.RaftPeerDiscoveryTimeoutSeconds,
                autoRebalanceEnabled: c.AutoRebalanceEnabled,
                rebalanceCheckIntervalSeconds: c.RebalanceCheckIntervalSeconds,
                rebalanceImbalanceThreshold: c.RebalanceImbalanceThreshold,
                reassignmentThrottleBytesPerSec: c.ReassignmentThrottleBytesPerSec,
                reassignmentMaxConcurrent: c.ReassignmentMaxConcurrent,
                interBrokerTransport: c.InterBrokerTransport,
                interBrokerCertificatePath: c.InterBrokerCertificatePath,
                interBrokerCertificatePassword: c.InterBrokerCertificatePassword,
                interBrokerCaCertificatePath: c.InterBrokerCaCertificatePath,
                processRoles: c.ProcessRoles,
                controllerQuorumVoters: c.ControllerQuorumVoters,
                offsetsTopicNumPartitions: c.OffsetsTopicNumPartitions,
                offsetsTopicReplicationFactor: c.OffsetsTopicReplicationFactor,
                transactionStateLogNumPartitions: c.TransactionStateLogNumPartitions,
                transactionStateLogReplicationFactor: c.TransactionStateLogReplicationFactor,
                shareStateTopicNumPartitions: c.ShareStateTopicNumPartitions,
                shareStateTopicReplicationFactor: c.ShareStateTopicReplicationFactor,
                replicationBindAddress: c.ReplicationBindAddress,
                brokerSessionTimeoutMs: c.BrokerSessionTimeoutMs,
                brokerMinFencedDwellMs: c.BrokerMinFencedDwellMs,
                raftIsolationTimeoutMs: c.RaftIsolationTimeoutMs,
                raftVoterChangeTimeoutMs: c.RaftVoterChangeTimeoutMs,
                raftSnapshotEntries: c.RaftSnapshotEntries,
                raftSnapshotRetainedEntries: c.RaftSnapshotRetainedEntries,
                raftConnectTimeoutMs: c.RaftConnectTimeoutMs,
                raftRequestTimeoutMs: c.RaftRequestTimeoutMs,
                // The HTTP endpoints too: a broker passes requests for the Connect worker on to the one that runs it (#282).
                clientListeners: [.. c.AdvertisedListeners(), .. composition.HttpListeners?.Invoke(c) ?? []],
                uncleanLeaderElectionEnable: c.UncleanLeaderElectionEnable);
        });

        services.AddSingleton(sp => new RecordBatchSerializer(
            sp.GetRequiredService<ILogger<RecordBatchSerializer>>()));

        services.AddSingleton<QueueViewManager>();
        services.AddSingleton<IQueueViewManager>(sp => sp.GetRequiredService<QueueViewManager>());
    }

    private static void AddFeatures(IServiceCollection services, BrokerConfig features)
    {
        services.AddSingleton(sp => new BandwidthQuotaManager(
            sp.GetRequiredService<BrokerConfig>().BandwidthQuota,
            sp.GetRequiredService<ILogger<BandwidthQuotaManager>>()));

        services.AddSingleton(sp => new QuotaManager(
            sp.GetRequiredService<BrokerConfig>().Quotas,
            sp.GetRequiredService<ILogger<QuotaManager>>(),
            sp.GetRequiredService<BrokerConfig>().DataDirectory));

        services.AddSingleton(sp => new DelegationTokenManager(
            sp.GetRequiredService<BrokerConfig>().DelegationTokens,
            sp.GetRequiredService<BrokerConfig>().DataDirectory,
            sp.GetRequiredService<ILogger<DelegationTokenManager>>()));

        if (features.Audit.Enabled && features.Audit.TopicSinkEnabled)
            services.AddSingleton(sp => new AuditTopicSink(
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetRequiredService<BrokerConfig>().Audit,
                sp.GetRequiredService<ILogger<AuditTopicSink>>()));

        services.AddSingleton(sp => new AuditLogger(
            sp.GetRequiredService<BrokerConfig>(),
            sp.GetRequiredService<ILogger<AuditLogger>>(),
            sp.GetService<AuditTopicSink>()));

        if (features.Deduplication.Enabled)
        {
            services.AddSingleton(sp =>
            {
                var metrics = sp.GetRequiredService<BrokerMetrics>();
                var deduplication = new DeduplicationManager(
                    sp.GetRequiredService<BrokerConfig>().Deduplication, metrics, sp.GetRequiredService<ILogger<DeduplicationManager>>());
                metrics.RegisterDedupAccessor(() => deduplication.TotalEntries);
                return deduplication;
            });
            services.AddSingleton<IDeduplicationManager>(sp => sp.GetRequiredService<DeduplicationManager>());
        }

        if (features.DelayDelivery.Enabled)
        {
            services.AddSingleton(sp =>
            {
                var metrics = sp.GetRequiredService<BrokerMetrics>();
                var delays = new DelayIndex(
                    sp.GetRequiredService<BrokerConfig>().DelayDelivery, metrics, sp.GetRequiredService<ILogger<DelayIndex>>());
                metrics.RegisterDelayAccessor(() => delays.PendingCount);
                return delays;
            });
            services.AddSingleton<IDelayIndex>(sp => sp.GetRequiredService<DelayIndex>());
        }

        if (features.Ttl.Enabled)
        {
            services.AddSingleton(sp =>
            {
                var metrics = sp.GetRequiredService<BrokerMetrics>();
                var ttl = new TtlIndex(
                    sp.GetRequiredService<BrokerConfig>().Ttl, metrics, sp.GetRequiredService<ILogger<TtlIndex>>());
                metrics.RegisterTtlAccessor(() => ttl.TrackedCount);
                return ttl;
            });
            services.AddSingleton<ITtlIndex>(sp => sp.GetRequiredService<TtlIndex>());
        }

        if (features.BrokerDlq.Enabled)
        {
            services.AddSingleton(sp => new DlqManager(
                sp.GetRequiredService<BrokerConfig>().BrokerDlq,
                sp.GetRequiredService<LogManager>(),
                sp.GetService<DelayIndex>(),
                sp.GetRequiredService<BrokerMetrics>(),
                sp.GetRequiredService<ILogger<DlqManager>>()));
        }

        // The access rules, shared by the Kafka handlers, the gRPC API and the REST API.
        if (features.Security.AclEnabled)
        {
            services.AddSingleton(BuildAclAuthorizer);
            services.AddSingleton<IAuthorizer>(sp => sp.GetRequiredService<AclAuthorizer>());
        }

        services.AddSingleton<LoggingTelemetryIngestor>();
        // KIP-714 telemetry ingestor: preserve the optional topic-sink decorator (Surgewave:Telemetry:
        // TopicSinkEnabled) host-side; the plugin's TelemetryApiHandler resolves the resulting ITelemetryIngestor.
        services.AddSingleton<ITelemetryIngestor>(sp =>
        {
            var telemetryConfig = sp.GetRequiredService<BrokerConfig>().Telemetry;
            ITelemetryIngestor ingestor =
                sp.GetRequiredService<LoggingTelemetryIngestor>();
            if (telemetryConfig.Enabled && telemetryConfig.TopicSinkEnabled)
            {
                var telemetrySink = new TelemetryTopicSink(
                    sp.GetRequiredService<LogManager>(),
                    sp.GetRequiredService<RecordBatchSerializer>(),
                    telemetryConfig,
                    sp.GetRequiredService<ILogger<TelemetryTopicSink>>());
                ingestor = new TopicForwardingTelemetryIngestor(ingestor, telemetrySink);
            }
            return ingestor;
        });
    }

    /// <summary>The contracts the protocols and the plugins resolve, so that they name no part of the broker.</summary>
    private static void AddContracts(IServiceCollection services)
    {
        // Neutral seams (Broker.Abstractions / Coordination) so the relocated Kafka handlers can resolve the
        // broker's concrete services without naming them (#59 b5).
        services.AddSingleton<IBrokerConfigView>(sp => sp.GetRequiredService<BrokerConfig>());

        services.AddSingleton<IDynamicBrokerConfig>(sp => sp.GetRequiredService<DynamicBrokerConfig>());

        services.AddSingleton<IBrokerMetrics>(sp => sp.GetRequiredService<BrokerMetrics>());

        services.AddSingleton<IQuotaManager>(sp => sp.GetRequiredService<QuotaManager>());

        services.AddSingleton<IBandwidthQuota>(sp => sp.GetRequiredService<BandwidthQuotaManager>());

        services.AddSingleton<IDelegationTokenService>(sp => sp.GetRequiredService<DelegationTokenManager>());

        services.AddSingleton<IAuditLogger>(sp => sp.GetRequiredService<AuditLogger>());

        services.AddSingleton<IProduceTransactionCoordinator>(sp => sp.GetRequiredService<TransactionCoordinator>());

        services.AddSingleton<ITransactionMarkerSink>(sp => sp.GetRequiredService<TransactionCoordinator>());

        services.AddSingleton(sp => sp.GetRequiredService<BrokerConfig>().Telemetry);
    }

    private static void AddListener(IServiceCollection services)
    {
        services.AddSingleton(sp => new KvBucketManager(
            sp.GetRequiredService<LogManager>(), sp.GetRequiredService<ILogger<KvBucketManager>>()));

        // Consumer lag, one calculator over the shared offsets: Kafka and native consumers commit there. A group that
        // only has offsets left, and no member, counts as empty.
        services.AddSingleton<ILagCalculator>(sp =>
        {
            var offsets = sp.GetRequiredService<OffsetStore>();
            var classic = sp.GetRequiredService<ConsumerGroupCoordinator>();
            var native = sp.GetRequiredService<NativeGroupCoordinator>();
            return new DefaultLagCalculator(
                new OffsetStoreProvider(offsets, Groups), new LogManagerWatermarkProvider(sp.GetRequiredService<LogManager>()));

            IEnumerable<(string GroupId, string State, int MemberCount)> Groups()
            {
                var groups = classic.GetGroupSummaries().ToDictionary(g => g.GroupId, StringComparer.Ordinal);
                foreach (var g in native.ListGroups())
                    groups.TryAdd(g.GroupId, (g.GroupId, g.State, 0));
                foreach (var id in offsets.GetGroupIds())
                    groups.TryAdd(id, (id, "Empty", 0));
                return groups.Values;
            }
        });

        // The listener, with every connection handler a protocol registered: none but the native one where Kafka is off.
        services.AddSingleton(sp =>
        {
            var broker = new SurgewaveBroker(
                sp.GetRequiredService<BrokerConfig>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetRequiredService<NativeGroupCoordinator>(),
                sp.GetRequiredService<TransactionCoordinator>(),
                sp.GetRequiredService<QuotaManager>(),
                sp.GetRequiredService<BrokerMetrics>(),
                sp.GetRequiredService<ILogger<SurgewaveBroker>>(),
                connectionHandlers: sp.GetServices<IConnectionHandler>(),
                schemaStore: sp.GetService<SchemaStore>(),
                compatibilityChecker: sp.GetService<CompatibilityChecker>(),
                pluginDiscovery: sp.GetService<PluginDiscovery>(),
                dlqManager: sp.GetService<DlqManager>(),
                crossTopicTxnManager: sp.GetService<CrossTopicTransactionManager>(),
                kvBucketManager: sp.GetRequiredService<KvBucketManager>(),
                lagCalculator: sp.GetRequiredService<ILagCalculator>(),
                loggerFactory: sp.GetRequiredService<ILoggerFactory>(),
                aclAuthorizer: sp.GetService<AclAuthorizer>(),
                signIn: sp.GetService<ISaslSignIn>());
            broker.SetPartitionLeadership(sp.GetService<IPartitionLeadership>());
            broker.SetCommitGate(sp.GetService<IPartitionCommitGate>());
            broker.SetDynamicConfig(sp.GetRequiredService<DynamicBrokerConfig>());
            return broker;
        });
        services.AddSingleton<BrokerEngine>();
        // For the transports beside TCP, which pass their streams on to it.
        services.AddSingleton<ISurgewaveStreamHandler>(sp => sp.GetRequiredService<SurgewaveBroker>());
    }

    private static AclAuthorizer BuildAclAuthorizer(IServiceProvider sp)
    {
        var sec = sp.GetRequiredService<BrokerConfig>().Security;
        var logger = sp.GetRequiredService<ILogger<AclAuthorizer>>();
        var authorizer = new AclAuthorizer(
            logger: logger,
            allowIfNoAclFound: sec.AllowIfNoAclFound,
            superUsers: sec.SuperUsers,
            aclFilePath: sec.AclFile);
        logger.LogInformation("ACL authorization enabled (AllowIfNoAclFound: {AllowIfNoAclFound}, SuperUsers: {SuperUsers})",
            sec.AllowIfNoAclFound,
            sec.SuperUsers.Length > 0 ? string.Join(", ", sec.SuperUsers) : "none");
        return authorizer;
    }
}
