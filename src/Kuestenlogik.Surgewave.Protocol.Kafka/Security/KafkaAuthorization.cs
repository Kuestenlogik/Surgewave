using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// What a client may ask over the Kafka protocol, asked in one place before a request reaches its handler: whether the
/// connection has to be signed in, and which rights the request takes, as Kafka's <c>KafkaApis</c> asks them.
/// </summary>
/// <remarks>
/// A request about one thing — a group, a transactional id, the cluster — is refused as a whole
/// (<see cref="RequestRefusedException"/>). One about several is carried out for those the client has the right to, and
/// answered with an error for the others; what a list leaves out is what the client may not see. Produce and Fetch ask
/// for each topic in their own handler, where the answer is put together, and the requests to the quorum of the
/// metadata log ask <see cref="QuorumAccess"/>.
/// </remarks>
internal sealed class KafkaAuthorization
{
    private const string TopicMessage = "Topic authorization failed.";
    private const string GroupMessage = "Group authorization failed.";
    private const string ClusterMessage = "Cluster authorization failed.";

    private readonly IAuthorizer? _authorizer;
    private readonly bool _signInRequired;
    private readonly bool _autoCreateTopics;
    private readonly LogManager? _topics;

    /// <summary>Asks nothing: every client may do everything.</summary>
    public static KafkaAuthorization None { get; } = new(null, signInRequired: false, autoCreateTopics: false, null);

    /// <param name="authorizer">Holds the rules; null where ACLs are off.</param>
    /// <param name="signInRequired">Whether a connection has to be signed in over SASL before it asks anything.</param>
    /// <param name="autoCreateTopics">Whether asking for the metadata of a topic can create it.</param>
    /// <param name="topics">Knows the names behind topic ids, and which topics there are.</param>
    public KafkaAuthorization(IAuthorizer? authorizer, bool signInRequired, bool autoCreateTopics, LogManager? topics)
    {
        _authorizer = authorizer;
        _signInRequired = signInRequired;
        _autoCreateTopics = autoCreateTopics;
        _topics = topics;
    }

    /// <summary>Has the request carried out by <paramref name="dispatcher"/> as far as the client has the rights.</summary>
    /// <exception cref="NotSignedInException">The connection has to be signed in and is not.</exception>
    /// <exception cref="RequestRefusedException">The client lacks a right the whole request takes.</exception>
    public Task<KafkaResponse> DispatchAsync(
        RequestDispatcher dispatcher, KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        if (_signInRequired && !context.ConnectionState.IsAuthenticated
            && request.ApiKey is not (ApiKey.ApiVersions or ApiKey.SaslHandshake or ApiKey.SaslAuthenticate))
        {
            throw new NotSignedInException(request.ApiKey);
        }

        return _authorizer is null
            ? dispatcher.DispatchAsync(request, context, cancellationToken)
            : AuthorizedAsync(new Rights(_authorizer, context.ConnectionState), dispatcher, request, context, cancellationToken);
    }

    private async Task<KafkaResponse> AuthorizedAsync(
        Rights rights, RequestDispatcher dispatcher, KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        RequireForAll(request, rights);
        var addRefusals = Restrict(request, rights);
        var response = await dispatcher.DispatchAsync(request, context, cancellationToken).ConfigureAwait(false);
        addRefusals?.Invoke(response);
        return response;
    }

    /// <summary>The rights without which nothing of the request is carried out.</summary>
    private void RequireForAll(KafkaRequest request, Rights rights)
    {
        switch (request)
        {
            case ProduceRequest { TransactionalId: { } id }: rights.RequireTransactionalId(AclOperation.Write, id); break;
            case FetchRequest { ReplicaId: >= 0 } or FetchRequest { ReplicaState.ReplicaId: >= 0 }:
                if (!rights.Cluster(AclOperation.ClusterAction))
                    throw new RequestRefusedException(ErrorCode.TopicAuthorizationFailed);
                break;

            case JoinGroupRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case SyncGroupRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case HeartbeatRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case LeaveGroupRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case OffsetCommitRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case OffsetFetchRequest { Groups: null } r: rights.RequireGroup(AclOperation.Describe, r.GroupId); break;
            case OffsetDeleteRequest r: rights.RequireGroup(AclOperation.Delete, r.GroupId); break;

            case ConsumerGroupHeartbeatRequest r:
                rights.RequireGroup(AclOperation.Read, r.GroupId);
                rights.RequireTopics(AclOperation.Describe, r.SubscribedTopicNames ?? []);
                break;
            case ShareGroupHeartbeatRequest r:
                rights.RequireGroup(AclOperation.Read, r.GroupId);
                rights.RequireTopics(AclOperation.Describe, r.SubscribedTopicNames ?? []);
                break;
            case ShareFetchRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case ShareAcknowledgeRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case AlterShareGroupOffsetsRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;
            case DeleteShareGroupOffsetsRequest r: rights.RequireGroup(AclOperation.Delete, r.GroupId); break;
            case StreamsGroupHeartbeatRequest r:
                rights.RequireGroup(AclOperation.Read, r.GroupId);
                RequireTopology(r.Topology, rights);
                break;
            case StreamsGroupTopologyDescriptionUpdateRequest r: rights.RequireGroup(AclOperation.Read, r.GroupId); break;

            case InitProducerIdRequest { TransactionalId: { } id }: rights.RequireTransactionalId(AclOperation.Write, id); break;
            case AddPartitionsToTxnRequest r: rights.RequireTransactionalId(AclOperation.Write, r.TransactionalId); break;
            case AddOffsetsToTxnRequest r:
                rights.RequireTransactionalId(AclOperation.Write, r.TransactionalId);
                rights.RequireGroup(AclOperation.Read, r.GroupId);
                break;
            case TxnOffsetCommitRequest r:
                rights.RequireTransactionalId(AclOperation.Write, r.TransactionalId);
                rights.RequireGroup(AclOperation.Read, r.GroupId);
                break;
            case EndTxnRequest r: rights.RequireTransactionalId(AclOperation.Write, r.TransactionalId); break;

            // In another's name: Kafka has a right of its own for it, on a resource Surgewave's ACLs do not have.
            case CreateDelegationTokenRequest { OwnerPrincipalName: { Length: > 0 } owner } r
                when !rights.Is(r.OwnerPrincipalType, owner):
                rights.RequireCluster(AclOperation.Alter);
                break;

            default:
                if (OnCluster(request.ApiKey) is { } operation)
                    rights.RequireCluster(operation);
                break;
        }
    }

    /// <summary>
    /// The right on the cluster an API takes; null for one that takes another right, or none. What brokers ask of one
    /// another, and an API that is not known here, takes <see cref="AclOperation.ClusterAction"/>.
    /// </summary>
    internal static AclOperation? OnCluster(ApiKey api) => api switch
    {
        ApiKey.DescribeLogDirs or ApiKey.DescribeAcls or ApiKey.DescribeUserScramCredentials or ApiKey.ListPartitionReassignments
            => AclOperation.Describe,
        ApiKey.AlterReplicaLogDirs or ApiKey.CreateAcls or ApiKey.DeleteAcls or ApiKey.AlterUserScramCredentials
            or ApiKey.ElectLeaders or ApiKey.AlterPartitionReassignments or ApiKey.UpdateFeatures or ApiKey.UnregisterBroker
            => AclOperation.Alter,
        ApiKey.DescribeClientQuotas or ApiKey.ListConfigResources => AclOperation.DescribeConfigs,
        ApiKey.AlterClientQuotas => AclOperation.AlterConfigs,

        // Signing in, and what every client asks before it knows anything.
        ApiKey.ApiVersions or ApiKey.SaslHandshake or ApiKey.SaslAuthenticate or ApiKey.DescribeCluster
            or ApiKey.GetTelemetrySubscriptions or ApiKey.PushTelemetry
            // The id of a producer without a transaction is only a number: Produce asks for the topics.
            or ApiKey.InitProducerId
            // A token is renewed and expired by who has it.
            or ApiKey.CreateDelegationToken or ApiKey.RenewDelegationToken or ApiKey.ExpireDelegationToken
            // They ask QuorumAccess, with a reason in the answer.
            or ApiKey.DescribeQuorum or ApiKey.AddRaftVoter or ApiKey.RemoveRaftVoter or ApiKey.UpdateRaftVoter
            => null,

        // Topics, groups and transactional ids.
        ApiKey.Produce or ApiKey.Fetch or ApiKey.ListOffsets or ApiKey.OffsetForLeaderEpoch or ApiKey.Metadata
            or ApiKey.DescribeTopicPartitions or ApiKey.CreateTopics or ApiKey.DeleteTopics or ApiKey.CreatePartitions
            or ApiKey.DeleteRecords or ApiKey.DescribeProducers or ApiKey.DescribeConfigs or ApiKey.AlterConfigs
            or ApiKey.IncrementalAlterConfigs or ApiKey.FindCoordinator or ApiKey.JoinGroup or ApiKey.SyncGroup
            or ApiKey.Heartbeat or ApiKey.LeaveGroup or ApiKey.OffsetCommit or ApiKey.OffsetFetch or ApiKey.OffsetDelete
            or ApiKey.DescribeGroups or ApiKey.ListGroups or ApiKey.DeleteGroups or ApiKey.ConsumerGroupHeartbeat
            or ApiKey.ConsumerGroupDescribe or ApiKey.ShareGroupHeartbeat or ApiKey.ShareGroupDescribe or ApiKey.ShareFetch
            or ApiKey.ShareAcknowledge or ApiKey.DescribeShareGroupOffsets or ApiKey.AlterShareGroupOffsets
            or ApiKey.DeleteShareGroupOffsets or ApiKey.StreamsGroupHeartbeat or ApiKey.StreamsGroupDescribe
            or ApiKey.StreamsGroupTopologyDescriptionUpdate or ApiKey.AddPartitionsToTxn or ApiKey.AddOffsetsToTxn
            or ApiKey.TxnOffsetCommit or ApiKey.EndTxn or ApiKey.DescribeTransactions or ApiKey.ListTransactions
            or ApiKey.DescribeDelegationToken
            => null,

        _ => AclOperation.ClusterAction,
    };

    /// <summary>A streams group makes the internal topics of its topology, so who joins with one has to be allowed to.</summary>
    private void RequireTopology(StreamsGroupHeartbeatRequest.TopologyInfo? topology, Rights rights)
    {
        foreach (var part in topology?.Subtopologies ?? [])
        {
            string[] made = [.. part.StateChangelogTopics.Select(t => t.Name), .. part.RepartitionSourceTopics.Select(t => t.Name)];
            rights.RequireTopics(AclOperation.Describe, [.. part.SourceTopics, .. part.RepartitionSinkTopics, .. made]);
            foreach (var topic in made)
            {
                if (IsMissing(topic) && !rights.MayCreate(topic))
                    throw new RequestRefusedException(ErrorCode.TopicAuthorizationFailed);
            }
        }
    }

    /// <summary>
    /// Takes out of the request what the client lacks the right to. Returns what puts the refusals into the answer, or
    /// null where there are none. What only reads is asked in full, and the answer loses what the client may not see.
    /// </summary>
    private Action<KafkaResponse>? Restrict(KafkaRequest request, Rights rights)
    {
        switch (request)
        {
            // ── Topics ──
            case MetadataRequest r: return RestrictMetadata(r, rights);

            case DescribeTopicPartitionsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Describe, t.Name));
                return Then<DescribeTopicPartitionsResponse>(refused, a => a.Topics.AddRange(refused.Select(t =>
                    new DescribeTopicPartitionsResponse.DescribeTopicPartitionsResponseTopic
                    {
                        ErrorCode = ErrorCode.TopicAuthorizationFailed, Name = t.Name, Partitions = [],
                    })));
            }

            case ListOffsetsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Describe, t.Topic));
                return Then<ListOffsetsResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new TopicPartitionOffsets
                {
                    Topic = t.Topic,
                    Partitions = [.. t.Partitions.Select(p => new PartitionOffsetInfo
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed, Timestamp = -1, Offset = -1,
                    })],
                })));
            }

            case OffsetForLeaderEpochRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Describe, t.Topic));
                return Then<OffsetForLeaderEpochResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new OffsetForLeaderEpochResponse.TopicResponse
                {
                    Topic = t.Topic,
                    Partitions = [.. t.Partitions.Select(p => new OffsetForLeaderEpochResponse.PartitionResponse
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    })],
                })));
            }

            case CreateTopicsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.MayCreate(t.Name));
                return Then<CreateTopicsResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new CreateTopicsResponse.TopicResult
                {
                    Name = t.Name, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                })));
            }

            case DeleteTopicsRequest r:
            {
                var refused = Take(r.Topics, t => !TopicOrUnknown(rights, AclOperation.Delete, t.Name, t.TopicId));
                return Then<DeleteTopicsResponse>(refused, a => a.Responses.AddRange(refused.Select(t => new DeleteTopicsResponse.TopicResult
                {
                    // Asked for by its id, the name is told to those alone who may see the topic.
                    Name = t.Name ?? (_topics?.ResolveTopicId(t.TopicId) is { } name && rights.Topic(AclOperation.Describe, name) ? name : null),
                    TopicId = t.TopicId,
                    ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    ErrorMessage = TopicMessage,
                })));
            }

            case CreatePartitionsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Alter, t.Name));
                return Then<CreatePartitionsResponse>(refused, a => a.Results.AddRange(refused.Select(t => new CreatePartitionsResponse.TopicResult
                {
                    Name = t.Name, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                })));
            }

            case DeleteRecordsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Delete, t.Topic));
                return Then<DeleteRecordsResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new DeleteRecordsResponse.TopicResult
                {
                    Topic = t.Topic,
                    Partitions = [.. t.Partitions.Select(p => new DeleteRecordsResponse.PartitionResult
                    {
                        Partition = p.Partition, LowWatermark = -1, ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    })],
                })));
            }

            case DescribeProducersRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Read, t.Name));
                return Then<DescribeProducersResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new DescribeProducersResponse.TopicResponse
                {
                    Name = t.Name,
                    Partitions = [.. t.PartitionIndexes.Select(p => new DescribeProducersResponse.PartitionResponse
                    {
                        PartitionIndex = p, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage, ActiveProducers = [],
                    })],
                })));
            }

            // ── Configurations ──
            case DescribeConfigsRequest r:
            {
                var refused = Take(r.Resources, t => !rights.Config(AclOperation.DescribeConfigs, t.ResourceType, t.ResourceName));
                return Then<DescribeConfigsResponse>(refused, a => a.Results.AddRange(refused.Select(t =>
                {
                    var (code, message) = ConfigRefusal(t.ResourceType);
                    return new DescribeConfigsResponse.DescribeConfigsResult
                    {
                        ErrorCode = code, ErrorMessage = message, ResourceType = t.ResourceType, ResourceName = t.ResourceName, Configs = [],
                    };
                })));
            }

            case AlterConfigsRequest r:
            {
                var refused = Take(r.Resources, t => !rights.Config(AclOperation.AlterConfigs, t.ResourceType, t.ResourceName));
                return Then<AlterConfigsResponse>(refused, a => a.Results.AddRange(refused.Select(t =>
                {
                    var (code, message) = ConfigRefusal(t.ResourceType);
                    return new AlterConfigsResponse.AlterConfigsResult
                    {
                        ErrorCode = code, ErrorMessage = message, ResourceType = t.ResourceType, ResourceName = t.ResourceName,
                    };
                })));
            }

            case IncrementalAlterConfigsRequest r:
            {
                var refused = Take(r.Resources, t => !rights.Config(AclOperation.AlterConfigs, (ConfigResourceType)t.ResourceType, t.ResourceName));
                return Then<IncrementalAlterConfigsResponse>(refused, a => a.Responses.AddRange(refused.Select(t =>
                {
                    var (code, message) = ConfigRefusal((ConfigResourceType)t.ResourceType);
                    return new IncrementalAlterConfigsResponse.AlterConfigsResourceResponse
                    {
                        ErrorCode = code, ErrorMessage = message, ResourceType = t.ResourceType, ResourceName = t.ResourceName,
                    };
                })));
            }

            // ── Groups ──
            case FindCoordinatorRequest { CoordinatorKeys: { } keys } r:
            {
                var refused = Take(keys, key => !rights.Coordinator(r.KeyType, key));
                return Then<FindCoordinatorResponse>(refused, a => a.Coordinators?.AddRange(refused.Select(key =>
                    new FindCoordinatorResponse.Coordinator
                    {
                        Key = key, NodeId = -1, Host = "", Port = -1, ErrorCode = CoordinatorRefusal(r.KeyType),
                    })));
            }

            case FindCoordinatorRequest r:
                if (!rights.Coordinator(r.KeyType, r.Key ?? ""))
                    throw new RequestRefusedException(CoordinatorRefusal(r.KeyType));
                return null;

            case OffsetCommitRequest r:
            {
                var refused = Take(r.Topics, t => !TopicOrUnknown(rights, AclOperation.Read, t.Topic, t.TopicId));
                return Then<OffsetCommitResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new TopicPartitionCommitResult
                {
                    Topic = t.Topic,
                    TopicId = t.TopicId,
                    Partitions = [.. t.Partitions.Select(p => new PartitionCommitResult
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    })],
                })));
            }

            case OffsetFetchRequest { Groups: { } groups }:
            {
                var refused = Take(groups, g => !rights.Group(AclOperation.Describe, g.GroupId));
                return answer =>
                {
                    if (answer is not OffsetFetchResponse { Groups: { } described })
                        return;
                    foreach (var group in described)
                        HideOffsets(group.Topics, groups.FirstOrDefault(g => g.GroupId == group.GroupId)?.Topics is not null, rights);
                    described.AddRange(refused.Select(g => new OffsetFetchResponseGroup
                    {
                        GroupId = g.GroupId, Topics = [], ErrorCode = ErrorCode.GroupAuthorizationFailed,
                    }));
                };
            }

            case OffsetFetchRequest r:
                return answer => HideOffsets((answer as OffsetFetchResponse)?.Topics, r.Topics is not null, rights);

            case OffsetDeleteRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Read, t.Name));
                return Then<OffsetDeleteResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new OffsetDeleteResponse.OffsetDeleteTopicResponse
                {
                    Name = t.Name,
                    Partitions = [.. t.Partitions.Select(p => new OffsetDeleteResponse.OffsetDeletePartitionResponse
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    })],
                })));
            }

            case DescribeGroupsRequest r:
            {
                var refused = Take(r.GroupIds, id => !rights.Group(AclOperation.Describe, id));
                return Then<DescribeGroupsResponse>(refused, a => a.Groups.AddRange(refused.Select(id => new DescribeGroupsResponse.DescribedGroup
                {
                    ErrorCode = ErrorCode.GroupAuthorizationFailed, ErrorMessage = GroupMessage, GroupId = id,
                    GroupState = "", ProtocolType = "", ProtocolData = "", Members = [], AuthorizedOperations = int.MinValue,
                })));
            }

            case ListGroupsRequest:
                return rights.Cluster(AclOperation.Describe)
                    ? null
                    : answer => (answer as ListGroupsResponse)?.Groups.RemoveAll(g => !rights.Group(AclOperation.Describe, g.GroupId));

            case DeleteGroupsRequest r:
            {
                var refused = Take(r.GroupIds, id => !rights.Group(AclOperation.Delete, id));
                return Then<DeleteGroupsResponse>(refused, a => a.Results.AddRange(refused.Select(id => new DeleteGroupsResponse.DeletableGroupResult
                {
                    GroupId = id, ErrorCode = ErrorCode.GroupAuthorizationFailed, ErrorMessage = GroupMessage,
                })));
            }

            case ConsumerGroupDescribeRequest r:
            {
                var refused = Take(r.GroupIds, id => !rights.Group(AclOperation.Describe, id));
                return answer =>
                {
                    if (answer is not ConsumerGroupDescribeResponse { Groups: var described })
                        return;
                    // As in Kafka: a group that reads a topic the client may not see is not described in part.
                    var hidden = Take(described, g => g.Members.Exists(m => m.MemberAssignment.TopicPartitions
                        .Concat(m.TargetAssignment.TopicPartitions).Select(t => t.TopicName).Concat(m.SubscribedTopicNames)
                        .Any(topic => !rights.Topic(AclOperation.Describe, topic))));
                    described.AddRange(refused.Select(id => Refused(id, ErrorCode.GroupAuthorizationFailed, GroupMessage)));
                    described.AddRange(hidden.Select(g => Refused(g.GroupId, ErrorCode.TopicAuthorizationFailed, HiddenTopics)));
                };

                static ConsumerGroupDescribeResponse.DescribedGroup Refused(string id, ErrorCode code, string message)
                    => new() { ErrorCode = code, ErrorMessage = message, GroupId = id, GroupState = "", AssignorName = "", Members = [] };
            }

            case ShareGroupDescribeRequest r:
            {
                var refused = Take(r.GroupIds, id => !rights.Group(AclOperation.Describe, id));
                return answer =>
                {
                    if (answer is not ShareGroupDescribeResponse { Groups: var described })
                        return;
                    var hidden = Take(described, g => g.Members.Exists(m => m.Assignment.TopicPartitions
                        .Select(t => t.TopicName).Concat(m.SubscribedTopicNames)
                        .Any(topic => !rights.Topic(AclOperation.Describe, topic))));
                    described.AddRange(refused.Select(id => Refused(id, ErrorCode.GroupAuthorizationFailed, GroupMessage)));
                    described.AddRange(hidden.Select(g => Refused(g.GroupId, ErrorCode.TopicAuthorizationFailed, HiddenTopics)));
                };

                static ShareGroupDescribeResponse.DescribedGroup Refused(string id, ErrorCode code, string message)
                    => new() { ErrorCode = code, ErrorMessage = message, GroupId = id, GroupState = "", AssignorName = "", Members = [] };
            }

            case StreamsGroupDescribeRequest r:
            {
                var refused = Take(r.GroupIds, id => !rights.Group(AclOperation.Describe, id));
                return answer =>
                {
                    if (answer is not StreamsGroupDescribeResponse { Groups: var described })
                        return;
                    var hidden = Take(described, g => (g.Topology?.Subtopologies ?? []).Exists(s => s.SourceTopics
                        .Concat(s.RepartitionSinkTopics).Concat(s.StateChangelogTopics.Select(t => t.Name)).Concat(s.RepartitionSourceTopics.Select(t => t.Name))
                        .Any(topic => !rights.Topic(AclOperation.Describe, topic))));
                    described.AddRange(refused.Select(id => Refused(id, ErrorCode.GroupAuthorizationFailed, GroupMessage)));
                    described.AddRange(hidden.Select(g => Refused(g.GroupId, ErrorCode.TopicAuthorizationFailed, HiddenTopics)));
                };

                static StreamsGroupDescribeResponse.DescribedGroup Refused(string id, ErrorCode code, string message)
                    => new() { ErrorCode = code, ErrorMessage = message, GroupId = id, GroupState = "", Members = [] };
            }

            case ShareFetchRequest r:
            {
                var refused = Take(r.Topics, t => !TopicOrUnknown(rights, AclOperation.Read, null, t.TopicId));
                return Then<ShareFetchResponse>(refused, a => a.Responses.AddRange(refused.Select(t => new ShareFetchResponse.ShareFetchableTopicResponse
                {
                    TopicId = t.TopicId,
                    Partitions = [.. t.Partitions.Select(p => new ShareFetchResponse.PartitionData
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                        CurrentLeader = new() { LeaderId = -1, LeaderEpoch = -1 }, AcquiredRecords = [],
                    })],
                })));
            }

            case ShareAcknowledgeRequest r:
            {
                var refused = Take(r.Topics, t => !TopicOrUnknown(rights, AclOperation.Read, null, t.TopicId));
                return Then<ShareAcknowledgeResponse>(refused, a => a.Responses.AddRange(refused.Select(t => new ShareAcknowledgeResponse.ShareAcknowledgeTopicResponse
                {
                    TopicId = t.TopicId,
                    Partitions = [.. t.Partitions.Select(p => new ShareAcknowledgeResponse.PartitionData
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                        CurrentLeader = new() { LeaderId = -1, LeaderEpoch = -1 },
                    })],
                })));
            }

            case DescribeShareGroupOffsetsRequest r:
            {
                var refused = Take(r.Groups, g => !rights.Group(AclOperation.Describe, g.GroupId));
                return answer =>
                {
                    if (answer is not DescribeShareGroupOffsetsResponse { Groups: var described })
                        return;
                    foreach (var group in described)
                    {
                        var hidden = Take(group.Topics, t => !rights.Topic(AclOperation.Describe, t.TopicName));
                        if (r.Groups.Find(g => g.GroupId == group.GroupId)?.Topics is null)
                            continue;
                        group.Topics.AddRange(hidden.Select(t => new DescribeShareGroupOffsetsResponse.DescribeTopicResult
                        {
                            TopicName = t.TopicName,
                            Partitions = [.. t.Partitions.Select(p => new DescribeShareGroupOffsetsResponse.DescribePartitionResult
                            {
                                PartitionIndex = p.PartitionIndex, StartOffset = -1, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                            })],
                        }));
                    }
                    described.AddRange(refused.Select(g => new DescribeShareGroupOffsetsResponse.DescribeGroupResult
                    {
                        GroupId = g.GroupId, Topics = [], ErrorCode = ErrorCode.GroupAuthorizationFailed, ErrorMessage = GroupMessage,
                    }));
                };
            }

            case AlterShareGroupOffsetsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Read, t.TopicName));
                return Then<AlterShareGroupOffsetsResponse>(refused, a => a.Responses.AddRange(refused.Select(t => new AlterShareGroupOffsetsResponse.AlterTopicResult
                {
                    TopicName = t.TopicName,
                    Partitions = [.. t.Partitions.Select(p => new AlterShareGroupOffsetsResponse.AlterPartitionResult
                    {
                        PartitionIndex = p.PartitionIndex, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                    })],
                })));
            }

            case DeleteShareGroupOffsetsRequest r:
            {
                var refused = Take(r.Topics, t => !rights.Topic(AclOperation.Read, t.TopicName));
                return Then<DeleteShareGroupOffsetsResponse>(refused, a => a.Responses.AddRange(refused.Select(t => new DeleteShareGroupOffsetsResponse.DeleteTopicResult
                {
                    TopicName = t.TopicName, ErrorCode = ErrorCode.TopicAuthorizationFailed, ErrorMessage = TopicMessage,
                })));
            }

            // ── Transactions ──
            case AddPartitionsToTxnRequest r:
            {
                if (r.Topics.Keys.All(topic => rights.Topic(AclOperation.Write, topic)))
                    return null;
                // All or nothing: a transaction without one of its partitions is not the one that was asked for.
                var asked = r.Topics.ToList();
                r.Topics.Clear();
                return answer =>
                {
                    if (answer is not AddPartitionsToTxnResponse { Results: var results })
                        return;
                    foreach (var (topic, partitions) in asked)
                    {
                        var code = rights.Topic(AclOperation.Write, topic) ? ErrorCode.OperationNotAttempted : ErrorCode.TopicAuthorizationFailed;
                        results[topic] = [.. partitions.Select(p => new AddPartitionsToTxnResponse.PartitionResult { Partition = p, ErrorCode = code })];
                    }
                };
            }

            case TxnOffsetCommitRequest r:
            {
                var refused = Take(r.Topics, t => !TopicOrUnknown(rights, AclOperation.Read, t.Name, t.TopicId));
                return Then<TxnOffsetCommitResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new TxnOffsetCommitResponse.TxnOffsetCommitTopicResult
                {
                    Name = t.Name,
                    TopicId = t.TopicId,
                    Partitions = [.. t.Partitions.Select(p => new TxnOffsetCommitResponse.TxnOffsetCommitPartitionResult
                    {
                        Partition = p.Partition, ErrorCode = ErrorCode.TopicAuthorizationFailed,
                    })],
                })));
            }

            case DescribeTransactionsRequest r:
            {
                var refused = Take(r.TransactionalIds, id => !rights.TransactionalId(AclOperation.Describe, id));
                return answer =>
                {
                    if (answer is not DescribeTransactionsResponse { TransactionStates: var states })
                        return;
                    foreach (var state in states)
                        state.Topics.RemoveAll(t => !rights.Topic(AclOperation.Describe, t.Topic));
                    states.AddRange(refused.Select(id => new DescribeTransactionsResponse.TransactionState
                    {
                        ErrorCode = ErrorCode.TransactionalIdAuthorizationFailed, TransactionalId = id, State = "", Topics = [],
                    }));
                };
            }

            case ListTransactionsRequest:
                return answer => (answer as ListTransactionsResponse)?.TransactionStates
                    .RemoveAll(t => !rights.TransactionalId(AclOperation.Describe, t.TransactionalId));

            // ── Delegation tokens ──
            case DescribeDelegationTokenRequest:
                // The answer has what a token is used with, so only its owner, those who may renew it and who has the
                // right to it are told.
                return answer => (answer as DescribeDelegationTokenResponse)?.Tokens.RemoveAll(t =>
                    !rights.Is(t.PrincipalType, t.PrincipalName)
                    && !t.Renewers.Exists(renewer => rights.Is(renewer.PrincipalType, renewer.PrincipalName))
                    && !rights.Allows(AclResourceType.DelegationToken, t.TokenId, AclOperation.Describe));

            default:
                return null;
        }
    }

    private const string HiddenTopics = "The group has described topic(s) that the client is not authorized to describe.";

    private Action<KafkaResponse>? RestrictMetadata(MetadataRequest request, Rights rights)
    {
        // Every topic is asked for: those the client may not see are left out, and it is not told that there are any.
        if (request.Topics is not { Count: > 0 } asked)
        {
            return answer => (answer as MetadataResponse)?.Topics
                .RemoveAll(t => t.Name is { } name && !rights.Topic(AclOperation.Describe, name));
        }

        var creates = _autoCreateTopics && request.AllowAutoTopicCreation;
        var refused = Take(asked, t =>
            !TopicOrUnknown(rights, AclOperation.Describe, t.Name, t.TopicId)
            || (creates && t.Name is { Length: > 0 } name && IsMissing(name) && !rights.MayCreate(name)));
        // No topic at all would ask for every one. An entry that names none asks for none.
        if (asked.Count == 0)
            asked.Add(new MetadataRequest.MetadataRequestTopic());
        return Then<MetadataResponse>(refused, a => a.Topics.AddRange(refused.Select(t => new MetadataResponse.MetadataResponseTopic
        {
            ErrorCode = ErrorCode.TopicAuthorizationFailed, Name = t.Name, TopicId = t.TopicId, Partitions = [],
        })));
    }

    // Offsets of a topic the client may not see: an error where it asked for the topic, left out where it asked for all.
    private void HideOffsets(List<TopicPartitionOffset>? topics, bool askedByTopic, Rights rights)
    {
        if (topics is null)
            return;
        var hidden = Take(topics, t => !TopicOrUnknown(rights, AclOperation.Describe, t.Topic, t.TopicId));
        if (!askedByTopic)
            return;
        topics.AddRange(hidden.Select(t => new TopicPartitionOffset
        {
            Topic = t.Topic,
            TopicId = t.TopicId,
            Partitions = [.. t.Partitions.Select(p => new PartitionOffsetMetadata
            {
                PartitionIndex = p.PartitionIndex, CommittedOffset = -1, Metadata = "", ErrorCode = ErrorCode.TopicAuthorizationFailed,
            })],
        }));
    }

    /// <summary>The right to a topic named by its name or its id. An id nobody has is for the handler to say so.</summary>
    private bool TopicOrUnknown(Rights rights, AclOperation operation, string? name, Guid id)
        => (string.IsNullOrEmpty(name) ? _topics?.ResolveTopicId(id) : name) is not { } topic || rights.Topic(operation, topic);

    private bool IsMissing(string topic) => _topics?.KnownTopic(topic) is null;

    private static ErrorCode CoordinatorRefusal(byte keyType) => keyType switch
    {
        1 => ErrorCode.TransactionalIdAuthorizationFailed,
        2 => ErrorCode.ClusterAuthorizationFailed,
        _ => ErrorCode.GroupAuthorizationFailed,
    };

    private static (ErrorCode Code, string Message) ConfigRefusal(ConfigResourceType type) => type switch
    {
        ConfigResourceType.Topic => (ErrorCode.TopicAuthorizationFailed, TopicMessage),
        ConfigResourceType.Group => (ErrorCode.GroupAuthorizationFailed, GroupMessage),
        _ => (ErrorCode.ClusterAuthorizationFailed, ClusterMessage),
    };

    /// <summary>Removes the elements that match from the list and returns them.</summary>
    private static List<T> Take<T>(List<T> list, Predicate<T> match)
    {
        var taken = list.FindAll(match);
        if (taken.Count > 0)
            list.RemoveAll(match);
        return taken;
    }

    private static Action<KafkaResponse>? Then<TResponse>(System.Collections.ICollection refused, Action<TResponse> add) where TResponse : KafkaResponse
        => refused.Count == 0 ? null : answer =>
        {
            if (answer is TResponse response)
                add(response);
        };

    /// <summary>The rights of the client of one connection.</summary>
    private readonly struct Rights(IAuthorizer authorizer, ConnectionState connection)
    {
        private readonly string _principal = connection.IsAuthenticated ? $"User:{connection.AuthenticatedUser}" : QuorumAccess.Anonymous;

        public bool Allows(AclResourceType type, string name, AclOperation operation)
            => authorizer.Authorize(_principal, connection.ClientHost, type, name, operation).IsAllowed;

        /// <summary>Whether the client is the principal.</summary>
        public bool Is(string? type, string name) => _principal == $"{(string.IsNullOrEmpty(type) ? "User" : type)}:{name}";

        public bool Cluster(AclOperation operation) => Allows(AclResourceType.Cluster, QuorumAccess.ClusterResource, operation);
        public bool Topic(AclOperation operation, string topic) => Allows(AclResourceType.Topic, topic, operation);
        public bool Group(AclOperation operation, string? group) => Allows(AclResourceType.Group, group ?? "", operation);
        public bool TransactionalId(AclOperation operation, string id) => Allows(AclResourceType.TransactionalId, id, operation);

        /// <summary>Topics are created with the right on the cluster, any of them, or on the topic.</summary>
        public bool MayCreate(string topic) => Cluster(AclOperation.Create) || Topic(AclOperation.Create, topic);

        public bool Config(AclOperation operation, ConfigResourceType type, string name) => type switch
        {
            ConfigResourceType.Topic => Topic(operation, name),
            ConfigResourceType.Group => Group(operation, name),
            _ => Cluster(operation),
        };

        public bool Coordinator(byte keyType, string key) => keyType switch
        {
            1 => TransactionalId(AclOperation.Describe, key),
            2 => Cluster(AclOperation.ClusterAction),
            _ => Group(AclOperation.Describe, key),
        };

        public void RequireCluster(AclOperation operation) => Require(Cluster(operation), ErrorCode.ClusterAuthorizationFailed);
        public void RequireGroup(AclOperation operation, string? group) => Require(Group(operation, group), ErrorCode.GroupAuthorizationFailed);
        public void RequireTransactionalId(AclOperation operation, string id)
            => Require(TransactionalId(operation, id), ErrorCode.TransactionalIdAuthorizationFailed);

        public void RequireTopics(AclOperation operation, IReadOnlyCollection<string> topics)
        {
            foreach (var topic in topics)
                Require(Topic(operation, topic), ErrorCode.TopicAuthorizationFailed);
        }

        private static void Require(bool allowed, ErrorCode otherwise)
        {
            if (!allowed)
                throw new RequestRefusedException(otherwise);
        }
    }
}

/// <summary>The client lacks a right that the whole request takes. It is answered with the code, wherever its API has one.</summary>
public sealed class RequestRefusedException(ErrorCode code) : Exception($"The client has no right to the request: {code}")
{
    /// <summary>What the client is told.</summary>
    public ErrorCode Code { get; } = code;
}

/// <summary>The broker takes requests of clients that signed in only, and this one did not. The connection is closed.</summary>
public sealed class NotSignedInException(ApiKey apiKey) : Exception($"{apiKey} request before the client signed in over SASL")
{
    /// <summary>The kind of request.</summary>
    public ApiKey ApiKey { get; } = apiKey;
}
