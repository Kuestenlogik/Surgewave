using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Broker.Startup;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Broker.Hosting;

/// <summary>
/// The gRPC services of a broker, each made from the broker's own parts in the container it is resolved from, so that two
/// brokers in one process have two of each. The Schema Registry and Connect have theirs with the host that runs them.
/// </summary>
internal static class BrokerGrpcServices
{
    public static void AddTo(IServiceCollection services)
    {
        services.AddSingleton(sp => new ProducerServiceImpl(sp.GetRequiredService<IPayloadProducer>()));
        services.AddSingleton(Consumer);
        services.AddSingleton(sp => new TopicServiceImpl(sp.GetRequiredService<LogManager>(), sp.GetRequiredService<BrokerEngine>().Cluster!.View));
        services.AddSingleton(Admin);
        services.AddSingleton(ConsumerGroups);
        services.AddSingleton(Cluster);
        services.AddSingleton(Transactions);
        services.AddSingleton(Quotas);
        services.AddSingleton(Security);
    }

    public static void MapTo(IEndpointRouteBuilder endpoints)
    {
        endpoints.MapGrpcService<ProducerServiceImpl>();
        endpoints.MapGrpcService<ConsumerServiceImpl>();
        endpoints.MapGrpcService<TopicServiceImpl>();
        endpoints.MapGrpcService<AdminServiceImpl>();
        endpoints.MapGrpcService<ConsumerGroupServiceImpl>();
        endpoints.MapGrpcService<ClusterServiceImpl>();
        endpoints.MapGrpcService<TransactionServiceImpl>();
        endpoints.MapGrpcService<QuotaServiceImpl>();
        endpoints.MapGrpcService<SecurityServiceImpl>();
    }

    /// <summary>Consuming, with the offsets of the group's coordinator.</summary>
    private static ConsumerServiceImpl Consumer(IServiceProvider services)
    {
        var logManager = services.GetRequiredService<LogManager>();
        // Offsets through the group's coordinator, as the Kafka path's OffsetCommit and OffsetFetch (#221).
        var grpcGroupOffsets = new Api.Grpc.Server.GroupOffsets(
            services.GetRequiredService<IConsumerGroupCoordinator>(),
            services.GetRequiredService<ICoordinatorLocator>());
        return new ConsumerServiceImpl(
            logManager,
            grpcGroupOffsets.CommitAsync,
            grpcGroupOffsets.Fetch,
            grpcGroupOffsets.CoordinatorOf,
            services.GetService<ITransactionOutcomes>());
    }

    /// <summary>The broker, its settings and elections.</summary>
    private static AdminServiceImpl Admin(IServiceProvider services)
    {
        var config = services.GetRequiredService<BrokerConfig>();
        var logManager = services.GetRequiredService<LogManager>();
        var clusterController = services.GetRequiredService<ClusterController>();
        // Kafka is the one protocol that shares the broker's listener; where it is on, settings go by its names.
        var kafka = services.GetServices<IConnectionHandler>().Any();
        return new AdminServiceImpl(
            config.BrokerId,
            config.Host,
            config.Port,
            config.GrpcPort,
            getPartitionInfo: (topic, partition) =>
            {
                var tp = new TopicPartition { Topic = topic, Partition = partition };
                var log = logManager.GetLog(tp);
                if (log == null) return null;
                return new PartitionInfoDto(
                    partition,
                    config.BrokerId,
                    [config.BrokerId],
                    [config.BrokerId],
                    log.HighWatermark,
                    log.LogStartOffset);
            },
            describeBrokerConfig: () =>
            {
                // Effective broker config from DynamicBrokerConfig (static values +
                // persisted dynamic overrides) instead of the former in-memory fake. By Kafka's names, and on a broker without
                // the Kafka protocol by the settings' own (#70).
                var dyn = services.GetRequiredService<DynamicBrokerConfig>();
                IReadOnlySet<string> dynamicKeys = kafka ? DynamicBrokerConfig.DynamicConfigKeys : DynamicBrokerConfig.DynamicSettings;
                IReadOnlySet<string> readOnly = kafka ? DynamicBrokerConfig.ReadOnlyConfigKeys : DynamicBrokerConfig.ReadOnlySettings;
                var entries = new List<BrokerConfigEntryDto>();
                foreach (var key in dynamicKeys
                             .Concat(readOnly)
                             .Distinct(StringComparer.OrdinalIgnoreCase)
                             .OrderBy(k => k, StringComparer.OrdinalIgnoreCase))
                {
                    var value = dyn.GetConfig(key) ?? "";
                    var isSensitive = key.Contains("password", StringComparison.OrdinalIgnoreCase)
                        || key.Contains("secret", StringComparison.OrdinalIgnoreCase)
                        || key.Contains("token", StringComparison.OrdinalIgnoreCase);
                    entries.Add(new BrokerConfigEntryDto(
                        key,
                        isSensitive && value.Length > 0 ? "********" : value,
                        IsDefault: !dyn.IsDynamicallySet(key),
                        IsReadOnly: readOnly.Contains(key),
                        IsSensitive: isSensitive));
                }
                return entries;
            },
            setBrokerConfig: (key, value) =>
                services.GetRequiredService<DynamicBrokerConfig>().SetConfig(key, value),
            // Through the controller from a broker that is not it (#297).
            electLeader: async (topic, partition) =>
                await clusterController.ElectLeaderOnRequestAsync(
                    new TopicPartition { Topic = topic, Partition = partition },
                    unclean: false,
                    CancellationToken.None) is ClusterRpcStatus.None or ClusterRpcStatus.ElectionNotNeeded);
    }

    /// <summary>Consumer groups of the native protocol.</summary>
    private static ConsumerGroupServiceImpl ConsumerGroups(IServiceProvider services)
    {
        var nativeGroupCoordinator = services.GetRequiredService<NativeGroupCoordinator>();
        return new ConsumerGroupServiceImpl(
            joinGroup: async (groupId, memberId, groupInstanceId, clientId, protocolType, sessionTimeoutMs, rebalanceTimeoutMs, protocols, cancellationToken) =>
            {
                var protoList = protocols.Select(p => new GroupProtocol(p.Name, p.Metadata)).ToList();
                var result = await nativeGroupCoordinator.JoinGroupAsync(groupId, memberId, groupInstanceId, clientId, protocolType, sessionTimeoutMs, rebalanceTimeoutMs, protoList, cancellationToken);
                return new JoinGroupResultDto(
                    result.ErrorCode,
                    result.GenerationId,
                    result.ProtocolName,
                    result.LeaderId,
                    result.MemberId,
                    result.Members.Select(m => new JoinGroupMemberDto(m.MemberId, m.GroupInstanceId, m.Metadata)).ToList());
            },
            syncGroup: async (groupId, memberId, generationId, assignments, cancellationToken) =>
            {
                var assignList = assignments.Select(a => new MemberAssignment(a.MemberId, a.Assignment)).ToList();
                var result = await nativeGroupCoordinator.SyncGroupAsync(groupId, memberId, generationId, assignList, cancellationToken);
                return new SyncGroupResultDto(result.ErrorCode, result.Assignment);
            },
            heartbeat: (groupId, memberId, generationId) =>
            {
                var result = nativeGroupCoordinator.Heartbeat(groupId, memberId, generationId);
                return new HeartbeatResultDto(result.ErrorCode);
            },
            leaveGroup: (groupId, memberId) =>
            {
                var result = nativeGroupCoordinator.LeaveGroup(groupId, memberId);
                return new LeaveGroupResultDto(result.ErrorCode);
            },
            listGroups: () => nativeGroupCoordinator.ListGroups()
                .Select(g => new GroupInfoDto(g.GroupId, g.ProtocolType, g.State)).ToList(),
            describeGroup: (groupId) =>
            {
                var result = nativeGroupCoordinator.DescribeGroup(groupId);
                return new DescribeGroupResultDto(
                    result.ErrorCode,
                    result.GroupId,
                    result.State,
                    result.ProtocolType,
                    result.ProtocolName,
                    result.GenerationId,
                    result.Members.Select(m => new GroupMemberInfoDto(m.MemberId, m.GroupInstanceId, m.ClientId, m.Metadata, m.Assignment)).ToList());
            },
            deleteGroup: (groupId) =>
            {
                var result = nativeGroupCoordinator.DeleteGroup(groupId);
                return new DeleteGroupResultDto(result.ErrorCode);
            },
            findCoordinator: (key, keyType) =>
            {
                var result = nativeGroupCoordinator.FindCoordinator(key, (byte)keyType);
                return new FindCoordinatorResultDto(result.ErrorCode, result.CoordinatorId, result.Host, result.Port);
            });
    }

    /// <summary>The cluster, its partitions and the quorum of its metadata log.</summary>
    private static ClusterServiceImpl Cluster(IServiceProvider services)
    {
        var config = services.GetRequiredService<BrokerConfig>();
        var logManager = services.GetRequiredService<LogManager>();
        var clusterState = services.GetRequiredService<ClusterState>();
        var clusteringConfig = services.GetRequiredService<ClusteringConfig>();
        var cluster = services.GetRequiredService<BrokerEngine>().Cluster!;
        var clusterView = cluster.View;
        var clusterController = cluster.Controller;
        // The rights to the quorum of the metadata log and the record of its changes (#347): the authorizer and the audit
        // log Kafka's requests are held against, where the broker has them.
        var quorumAccess = new QuorumAccess(
            services.GetService<IAuthorizer>(),
            services.GetService<IAuditLogger>());
        return new ClusterServiceImpl(
            getClusterInfo: () =>
            {
                // The cluster's topics, controller and id (#272): the broker asked counted the topics it holds a replica of
                // and named itself the controller.
                var topics = clusterView.Topics;
                return new ClusterInfoDto(
                    config.BrokerId, config.Host, config.Port, topics.Count, topics.Sum(t => t.PartitionCount),
                    ControllerId: clusterView.ControllerId, ClusterId: clusterState.ClusterId);
            },
            listBrokers: () =>
            {
                // Real broker list from the ClusterState instead of a hard-coded
                // single-broker entry; in single-node operation the
                // ClusterController registers this broker itself.
                // IsAlive was hardcoded true because nothing in this process knew any better. With the
                // failure detector wired (#121) it can answer honestly — and must, since a dead broker now
                // stays in Brokers while its health record says otherwise.
                var brokers = clusterView.Brokers
                    .Select(b => new BrokerInfoDto(
                        b.Broker.BrokerId, b.Broker.Host, b.Broker.Port,
                        b.IsController,
                        b.IsAlive,
                        b.Broker.Rack,
                        PeerTransport: clusteringConfig.InterBrokerTransport,
                        b.IsFenced))
                    .ToList();

                return brokers.Count > 0
                    ? brokers
                    : [new BrokerInfoDto(config.BrokerId, config.Host, config.Port, true, true, null,
                        PeerTransport: clusteringConfig.InterBrokerTransport)];
            },
            getMetadata: (topicNames) =>
            {
                // The cluster's topics, and who leads and replicates each partition as the cluster knows it (#272): the
                // broker asked named itself the leader and the only replica of every partition of the topics it holds.
                var allTopics = clusterView.Topics.OrderBy(t => t.Name, StringComparer.Ordinal).ToList();
                var filteredTopics = topicNames != null && topicNames.Count > 0
                    ? allTopics.Where(t => topicNames.Contains(t.Name)).ToList()
                    : allTopics;

                return filteredTopics.Select(t => new TopicMetadataDto(
                    t.Name,
                    t.PartitionCount,
                    Enumerable.Range(0, t.PartitionCount)
                        .Select(p => clusterView.Partition(new TopicPartition { Topic = t.Name, Partition = p }) is { } partition
                            ? new PartitionMetadataDto(p, partition.Leader, [.. partition.Replicas], [.. partition.Isr])
                            : new PartitionMetadataDto(p, config.BrokerId, [config.BrokerId], [config.BrokerId]))
                        .ToList(),
                    t.ReplicationFactor
                )).ToList();
            },
            alterReassignments: (reassignments) =>
            {
                // Real execution through the PartitionReassignmentManager (the same
                // path as the Kafka wire ClusterAdminHandler) instead of a fake success.
                var manager = services.GetRequiredService<PartitionReassignmentManager>();
                var results = new List<ReassignmentResultDto>();
                foreach (var r in reassignments)
                {
                    var tp = new TopicPartition { Topic = r.Topic, Partition = r.Partition };
                    var status = manager.ReassignAsync(tp, r.Replicas, CancellationToken.None).GetAwaiter().GetResult();
                    var done = status == ClusterRpcStatus.None;
                    results.Add(new ReassignmentResultDto(r.Topic, r.Partition, done,
                        done ? null : manager.GetReassignment(tp)?.ErrorMessage ?? $"The reassignment was refused: {status}"));
                }

                return results;
            },
            listReassignments: () =>
            {
                var manager = services.GetRequiredService<PartitionReassignmentManager>();
                return [.. manager.GetActiveReassignments().Select(s => new OngoingReassignmentDto(
                    s.Topic, s.Partition, s.TargetReplicas, s.AddingReplicas, s.RemovingReplicas))];
            },
            triggerCompaction: async (partitions) =>
            {
                if (partitions?.Exists(p => logManager.GetTopicMetadata(p.Topic) is null) == true)
                    return new CompactionResultDto(false, 0, 0, 0);
                var result = await logManager.ApplyCompactionAsync(
                    partitions is null ? null : tp => partitions.Contains((tp.Topic, tp.Partition)), CancellationToken.None);
                return new CompactionResultDto(true, (int)result.RecordsRemoved, result.BytesRemoved, result.SegmentsCompacted);
            },
            getCompactionStatus: (partitions) =>
            {
                var topics = logManager.ListTopics()
                    .Where(t => t.CleanupPolicy.HasFlag(CleanupPolicy.Compact))
                    .ToList();

                var result = new List<CompactionStatusDto>();
                foreach (var topic in topics)
                {
                    for (int p = 0; p < topic.PartitionCount; p++)
                    {
                        var tp = new TopicPartition { Topic = topic.Name, Partition = p };
                        var stats = logManager.GetCompactionStats(tp);
                        var dirtyRatio = logManager.GetDirtyRatio(tp) ?? 0.0;
                        result.Add(new CompactionStatusDto(
                            topic.Name, p,
                            CompactionEnabled: true,
                            LastCompactionTime: stats?.LastCompaction.ToUnixTimeMilliseconds() ?? 0,
                            CompactionRatio: dirtyRatio));
                    }
                }
                return result;
            },
            // The quorum of the metadata log and the changes of its voters (#343): the leader's, whichever broker is asked.
            // Asked for the right and recorded as Kafka's requests are (#347).
            describeQuorum: (caller, ct) =>
                QuorumApi.DescribeAsync(clusterController, clusterState, quorumAccess, caller, ct),
            changeVoter: (change, caller, ct) =>
                QuorumApi.ChangeAsync(clusterController, clusterState, quorumAccess, change, caller, ct));
    }

    // #59 b5: the native gRPC transaction service returns Kafka-numbered txn error codes; map the
    // neutral TxnErrorStatus here rather than reaching into the Kafka plugin's TransactionApiHandler.
    // Values are the standard Kafka error codes (INVALID_PRODUCER_EPOCH=47, INVALID_TXN_STATE=48,
    // UNKNOWN_PRODUCER_ID=59, UNKNOWN_TOPIC_ID=100) — identical to the former ToErrorCode mapping.
    private static int TxnStatusToWireCode(TxnErrorStatus status) => status switch
    {
        TxnErrorStatus.InvalidProducerEpoch => 47,
        TxnErrorStatus.InvalidTxnState => 48,
        TxnErrorStatus.UnknownProducerId => 59,
        TxnErrorStatus.UnknownTopicId => 100,
        _ => 0,
    };

    /// <summary>Transactions.</summary>
    private static TransactionServiceImpl Transactions(IServiceProvider services)
    {
        var transactionCoordinator = services.GetRequiredService<TransactionCoordinator>();
        return new TransactionServiceImpl(
            initProducerId: async (transactionalId, transactionTimeoutMs, producerId, producerEpoch, ct) =>
            {
                var command = new InitProducerIdCommand
                {
                    TransactionalId = transactionalId,
                    TransactionTimeoutMs = transactionTimeoutMs,
                    ProducerId = producerId,
                    ProducerEpoch = (short)producerEpoch
                };
                var response = await transactionCoordinator.InitProducerIdAsync(command, ct);
                return new InitProducerIdResultDto(TxnStatusToWireCode(response.Status), response.ProducerId, response.ProducerEpoch);
            },
            addPartitionsToTxn: async (transactionalId, producerId, producerEpoch, partitions, ct) =>
            {
                var commandTopics = partitions.GroupBy(p => p.Topic)
                    .Select(g => new AddPartitionsTopic(g.Key, g.Select(p => p.Partition).ToList()))
                    .ToList();
                var command = new AddPartitionsToTxnCommand
                {
                    TransactionalId = transactionalId,
                    ProducerId = producerId,
                    ProducerEpoch = (short)producerEpoch,
                    Topics = commandTopics
                };
                var response = await transactionCoordinator.AddPartitionsToTxnAsync(command, ct);
                var results = response.Topics.SelectMany(t =>
                    t.Partitions.Select(p => (t.Topic, p.Partition, TxnStatusToWireCode(p.Status)))).ToList();
                return new AddPartitionsToTxnResultDto(results);
            },
            addOffsetsToTxn: async (transactionalId, producerId, producerEpoch, groupId, ct) =>
            {
                var command = new AddOffsetsToTxnCommand
                {
                    TransactionalId = transactionalId,
                    ProducerId = producerId,
                    ProducerEpoch = (short)producerEpoch,
                    GroupId = groupId
                };
                var response = await transactionCoordinator.AddOffsetsToTxnAsync(command, ct);
                return new AddOffsetsToTxnResultDto(TxnStatusToWireCode(response.Status));
            },
            txnOffsetCommit: async (transactionalId, groupId, producerId, producerEpoch, generationId, memberId, offsets, ct) =>
            {
                // gRPC path is name-keyed; v6 (TopicId) is a wire-only concern.
                var topicEntries = offsets.GroupBy(o => o.Topic)
                    .Select(g => new TxnOffsetCommitTopic
                    {
                        Name = g.Key,
                        TopicId = Guid.Empty,
                        Partitions = g.Select(o => new TxnOffsetCommitPartition(o.Partition, o.Offset, o.Metadata)).ToList()
                    })
                    .ToList();
                var command = new TxnOffsetCommitCommand
                {
                    TransactionalId = transactionalId,
                    GroupId = groupId,
                    ProducerId = producerId,
                    ProducerEpoch = (short)producerEpoch,
                    Topics = topicEntries
                };
                var response = await transactionCoordinator.TxnOffsetCommitAsync(command, ct);
                var results = response.Topics.SelectMany(t =>
                    t.Partitions.Select(p => (t.Name ?? string.Empty, p.Partition, TxnStatusToWireCode(p.Status)))).ToList();
                return new TxnOffsetCommitResultDto(results);
            },
            endTxn: async (transactionalId, producerId, producerEpoch, commit, ct) =>
            {
                var command = new EndTxnCommand
                {
                    TransactionalId = transactionalId,
                    ProducerId = producerId,
                    ProducerEpoch = (short)producerEpoch,
                    Committed = commit
                };
                var response = await transactionCoordinator.EndTxnAsync(command, ct);
                return new EndTxnResultDto(TxnStatusToWireCode(response.Status));
            },
            listTransactions: (statesFilter, producerIdFilter) =>
            {
                var results = transactionCoordinator.ListTransactions(statesFilter, producerIdFilter);
                return results.Select(t => new TransactionListingDto(t.TransactionalId, t.ProducerId, t.State)).ToList();
            },
            describeTransactions: (transactionalIds) =>
            {
                var results = transactionCoordinator.DescribeTransactions(transactionalIds);
                return results.Select(t => new TransactionDescriptionDto(
                    t.TransactionalId,
                    t.State,
                    t.ProducerId,
                    t.ProducerEpoch,
                    t.TransactionTimeoutMs,
                    t.TransactionStartTimeMs,
                    t.Partitions,
                    t.ErrorCode)).ToList();
            });
    }

    /// <summary>Quotas of clients.</summary>
    private static QuotaServiceImpl Quotas(IServiceProvider services)
    {
        var quotaManager = services.GetRequiredService<QuotaManager>();
        return new QuotaServiceImpl(
            getQuotaConfig: () =>
            {
                var cfg = quotaManager.Config;
                return new QuotaConfigDto(
                    cfg.Enabled,
                    cfg.ProducerBytesPerSecond,
                    cfg.ProducerBurstBytes,
                    cfg.ConsumerBytesPerSecond,
                    cfg.ConsumerBurstBytes,
                    cfg.MaxThrottleTimeMs,
                    cfg.ClientInactivityTimeoutMinutes);
            },
            setQuotaConfig: (enabled, producerBytesPerSecond, producerBurstBytes, consumerBytesPerSecond, consumerBurstBytes, maxThrottleTimeMs, clientInactivityTimeoutMinutes) =>
            {
                quotaManager.UpdateConfig(
                    enabled,
                    producerBytesPerSecond,
                    producerBurstBytes,
                    consumerBytesPerSecond,
                    consumerBurstBytes,
                    maxThrottleTimeMs,
                    clientInactivityTimeoutMinutes);
            },
            describeClientQuotas: (clientId) =>
            {
                var stats = quotaManager.GetClientStats(clientId);
                if (stats == null) return null;
                return new ClientQuotaStatsDto(
                    clientId,
                    stats.TotalProducedBytes,
                    stats.TotalFetchedBytes,
                    stats.ProduceThrottleCount,
                    stats.FetchThrottleCount,
                    stats.AvailableProduceTokens,
                    stats.AvailableFetchTokens,
                    new DateTimeOffset(stats.LastActivity).ToUnixTimeMilliseconds());
            },
            listClientQuotas: () =>
            {
                return quotaManager.GetAllClientStats()
                    .Select(x => new ClientQuotaStatsDto(
                        x.ClientId,
                        x.Stats.TotalProducedBytes,
                        x.Stats.TotalFetchedBytes,
                        x.Stats.ProduceThrottleCount,
                        x.Stats.FetchThrottleCount,
                        x.Stats.AvailableProduceTokens,
                        x.Stats.AvailableFetchTokens,
                        new DateTimeOffset(x.Stats.LastActivity).ToUnixTimeMilliseconds()))
                    .ToList();
            });
    }

    /// <summary>ACLs.</summary>
    private static SecurityServiceImpl Security(IServiceProvider services)
    {
        // None where ACLs are off; the answers say so.
        var aclAuthorizer = services.GetService<AclAuthorizer>();
        return new SecurityServiceImpl(
            describeAcls: (filter) =>
            {
                if (aclAuthorizer == null)
                    return [];

                var aclFilter = filter != null ? AclEnumMapper.CreateAclFilter(filter) : null;
                return aclAuthorizer.ListAcls(aclFilter)
                    .Select(AclEnumMapper.ConvertToAclBindingDto)
                    .ToList();
            },
            createAcls: (acls) =>
            {
                if (aclAuthorizer == null)
                    // Honest instead of a fake success — the same semantics as SecurityApiHandler (SECURITY_DISABLED).
                    return acls.Select(_ => AclErrorCodes.SecurityDisabled).ToList();

                var errorCodes = new List<int>();
                foreach (var acl in acls)
                {
                    try
                    {
                        var entry = new AclEntry
                        {
                            Principal = acl.Principal,
                            Host = acl.Host,
                            ResourceType = AclEnumMapper.MapProtoToInternalResourceType(acl.ResourceType),
                            ResourceName = acl.ResourceName,
                            PatternType = AclEnumMapper.MapProtoToInternalPatternType(acl.PatternType),
                            Operation = AclEnumMapper.MapProtoToInternalOperation(acl.Operation),
                            Permission = AclEnumMapper.MapProtoToInternalPermission(acl.Permission)
                        };
                        if (entry.Validate() is not null)
                        {
                            errorCodes.Add(AclErrorCodes.InvalidRequest);
                            continue;
                        }

                        aclAuthorizer.AddAcl(entry);
                        aclAuthorizer.SaveToFile();
                        errorCodes.Add(0); // Success
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        errorCodes.Add(AclErrorCodes.NotSaved);
                    }
                    catch
                    {
                        errorCodes.Add(-1); // Unknown error
                    }
                }
                return errorCodes;
            },
            deleteAcls: (filters) =>
            {
                if (aclAuthorizer == null)
                    return filters.Select(_ => (new List<AclBindingDto>(), AclErrorCodes.SecurityDisabled)).ToList();

                var results = new List<(List<AclBindingDto> MatchingAcls, int ErrorCode)>();
                foreach (var filter in filters)
                {
                    var matchingAcls = new List<AclBindingDto>();
                    try
                    {
                        var aclFilter = AclEnumMapper.CreateAclFilter(filter);

                        // Find matching ACLs before deletion
                        matchingAcls = aclAuthorizer.ListAcls(aclFilter)
                            .Select(AclEnumMapper.ConvertToAclBindingDto)
                            .ToList();

                        // Remove matching ACLs
                        aclAuthorizer.RemoveAcls(aclFilter);
                        aclAuthorizer.SaveToFile();

                        results.Add((matchingAcls, 0));
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        results.Add((matchingAcls, AclErrorCodes.NotSaved));
                    }
                    catch
                    {
                        results.Add(([], -1));
                    }
                }
                return results;
            });
    }
}
