using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Coordination.ShareGroups;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Handler for share group APIs (KIP-932): ShareGroupHeartbeat, ShareGroupDescribe, ShareFetch,
/// ShareAcknowledge, DescribeShareGroupOffsets, AlterShareGroupOffsets, DeleteShareGroupOffsets.
/// This is the Kafka-DTO &lt;-&gt; neutral ADAPTER for <see cref="IShareGroupCoordinator"/> (#59):
/// it decodes each wire request into a protocol-neutral command, calls the coordinator, and
/// re-encodes the neutral result (wire envelope CorrelationId/ApiVersion/NodeEndpoints, status ->
/// ErrorCode). The fetched record bytes flow through by reference (zero-copy). The coordinator
/// references no Kafka type; this is the piece that moves into the Kafka protocol plugin later.
/// </summary>
public sealed class ShareGroupApiHandler : IKafkaRequestHandler
{
    // What a fetch of version 0 brings, which has no field to say.
    private const int DefaultMaxRecords = 100;

    private readonly IShareGroupCoordinator _coordinator;
    private readonly ILogger<ShareGroupApiHandler> _logger;

    /// <inheritdoc/>
    public IEnumerable<ApiKey> SupportedApiKeys =>
    [
        ApiKey.ShareGroupHeartbeat,
        ApiKey.ShareGroupDescribe,
        ApiKey.ShareFetch,
        ApiKey.ShareAcknowledge,
        ApiKey.DescribeShareGroupOffsets,
        ApiKey.AlterShareGroupOffsets,
        ApiKey.DeleteShareGroupOffsets
    ];

    /// <summary>Creates the handler of the share group requests.</summary>
    public ShareGroupApiHandler(
        IShareGroupCoordinator coordinator,
        ILogger<ShareGroupApiHandler> logger)
    {
        _coordinator = coordinator;
        _logger = logger;
    }

    private IPartitionLeadership? _leadership;

    /// <summary>
    /// Supplies where the leaders are that a share consumer is sent to (KIP-951, #247). A setter as for
    /// <see cref="DataApiHandler.SetPartitionLeadership"/>: the embedded runtime makes the handler before its cluster.
    /// </summary>
    public void SetPartitionLeadership(IPartitionLeadership? leadership) => _leadership = leadership;

    /// <inheritdoc/>
    public async Task<KafkaResponse> HandleAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        return request switch
        {
            ShareGroupHeartbeatRequest r => ToHeartbeatResponse(await _coordinator.HeartbeatAsync(ToHeartbeatCommand(r), cancellationToken), r),
            ShareGroupDescribeRequest r => ToDescribeResponse(_coordinator.Describe(r.GroupIds), r),
            // MaxRecords is there from version 1 and cannot be negative; it was taken for "no limit given" and
            // became 100. 0 stays valid: a request that carries acknowledgements only.
            ShareFetchRequest { ApiVersion: >= 1, MaxRecords: < 0 } r => new ShareFetchResponse
            {
                CorrelationId = r.CorrelationId,
                ApiVersion = r.ApiVersion,
                ErrorCode = ErrorCode.InvalidRequest,
                ErrorMessage = $"maxRecords must not be negative, but found {r.MaxRecords}.",
                Responses = [],
                NodeEndpoints = [],
            },
            ShareFetchRequest r => ToShareFetchResponse(await _coordinator.ShareFetchAsync(ToShareFetchCommand(r), cancellationToken), r, context.ConnectionState.Listener),
            ShareAcknowledgeRequest r => ToShareAcknowledgeResponse(await _coordinator.ShareAcknowledgeAsync(ToShareAcknowledgeCommand(r), cancellationToken), r, context.ConnectionState.Listener),
            DescribeShareGroupOffsetsRequest r => ToDescribeOffsetsResponse(await _coordinator.DescribeOffsetsAsync(ToDescribeOffsetsCommand(r), cancellationToken), r),
            AlterShareGroupOffsetsRequest r => ToAlterOffsetsResponse(await _coordinator.AlterOffsetsAsync(ToAlterOffsetsCommand(r), cancellationToken), r),
            DeleteShareGroupOffsetsRequest r => ToDeleteOffsetsResponse(await _coordinator.DeleteOffsetsAsync(ToDeleteOffsetsCommand(r), cancellationToken), r),
            _ => throw new NotSupportedException($"Request type {request.ApiKey} not supported by ShareGroupApiHandler")
        };
    }

    private static ErrorCode ToErrorCode(ShareGroupErrorStatus status) => status switch
    {
        ShareGroupErrorStatus.None => ErrorCode.None,
        ShareGroupErrorStatus.InvalidGroupId => ErrorCode.InvalidGroupId,
        ShareGroupErrorStatus.UnknownTopicId => ErrorCode.UnknownTopicId,
        ShareGroupErrorStatus.UnknownTopicOrPartition => ErrorCode.UnknownTopicOrPartition,
        ShareGroupErrorStatus.NonEmptyGroup => ErrorCode.NonEmptyGroup,
        ShareGroupErrorStatus.InvalidRequest => ErrorCode.InvalidRequest,
        ShareGroupErrorStatus.Unknown => ErrorCode.Unknown,
        ShareGroupErrorStatus.NotCoordinator => ErrorCode.NotCoordinator,
        ShareGroupErrorStatus.CoordinatorLoadInProgress => ErrorCode.CoordinatorLoadInProgress,
        ShareGroupErrorStatus.CoordinatorNotAvailable => ErrorCode.CoordinatorNotAvailable,
        ShareGroupErrorStatus.NotLeaderOrFollower => ErrorCode.NotLeaderForPartition,
        ShareGroupErrorStatus.InvalidRecordState => ErrorCode.InvalidRecordState,
        ShareGroupErrorStatus.ShareSessionNotFound => ErrorCode.ShareSessionNotFound,
        ShareGroupErrorStatus.InvalidShareSessionEpoch => ErrorCode.InvalidShareSessionEpoch,
        _ => ErrorCode.Unknown,
    };

    // ── ShareGroupHeartbeat ─────────────────────────────────────────────────

    private static ShareGroupHeartbeatCommand ToHeartbeatCommand(ShareGroupHeartbeatRequest r)
        => new()
        {
            GroupId = r.GroupId,
            MemberId = r.MemberId,
            MemberEpoch = r.MemberEpoch,
            ClientId = r.ClientId,
            RackId = r.RackId,
            SubscribedTopicNames = r.SubscribedTopicNames,
        };

    private static ShareGroupHeartbeatResponse ToHeartbeatResponse(ShareGroupHeartbeatResult result, ShareGroupHeartbeatRequest r)
        => new()
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ErrorCode.None,
            MemberId = result.MemberId,
            MemberEpoch = result.MemberEpoch,
            HeartbeatIntervalMs = result.HeartbeatIntervalMs,
            Assignment = result.Assignment == null ? null : ToHeartbeatAssignment(result.Assignment),
        };

    private static ShareGroupHeartbeatResponse.AssignmentInfo ToHeartbeatAssignment(ShareAssignment assignment)
    {
        var topicPartitions = new List<ShareGroupHeartbeatResponse.TopicPartitions>(assignment.TopicPartitions.Count);
        foreach (var tp in assignment.TopicPartitions)
        {
            topicPartitions.Add(new ShareGroupHeartbeatResponse.TopicPartitions { TopicId = tp.TopicId, Partitions = [.. tp.Partitions] });
        }
        return new ShareGroupHeartbeatResponse.AssignmentInfo { TopicPartitions = topicPartitions };
    }

    // ── ShareGroupDescribe ──────────────────────────────────────────────────

    private static ShareGroupDescribeResponse ToDescribeResponse(IReadOnlyList<ShareGroupDescription> descriptions, ShareGroupDescribeRequest r)
    {
        var groups = new List<ShareGroupDescribeResponse.DescribedGroup>(descriptions.Count);
        foreach (var d in descriptions)
        {
            if (d.Status == ShareGroupErrorStatus.InvalidGroupId)
            {
                groups.Add(new ShareGroupDescribeResponse.DescribedGroup
                {
                    ErrorCode = ErrorCode.InvalidGroupId,
                    GroupId = d.GroupId,
                    GroupState = "",
                    AssignorName = "uniform",
                    Members = []
                });
                continue;
            }

            var members = new List<ShareGroupDescribeResponse.Member>(d.Members.Count);
            foreach (var m in d.Members)
            {
                members.Add(new ShareGroupDescribeResponse.Member
                {
                    MemberId = m.MemberId,
                    RackId = m.RackId,
                    MemberEpoch = m.MemberEpoch,
                    ClientId = m.ClientId,
                    ClientHost = m.ClientHost,
                    SubscribedTopicNames = [.. m.SubscribedTopicNames],
                    Assignment = ToDescribeAssignment(m.Assignment),
                });
            }

            groups.Add(new ShareGroupDescribeResponse.DescribedGroup
            {
                ErrorCode = ErrorCode.None,
                GroupId = d.GroupId,
                GroupState = d.GroupState,
                GroupEpoch = d.GroupEpoch,
                AssignmentEpoch = d.AssignmentEpoch,
                AssignorName = d.AssignorName,
                Members = members,
            });
        }

        return new ShareGroupDescribeResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            Groups = groups,
        };
    }

    private static ShareGroupDescribeResponse.AssignmentInfo ToDescribeAssignment(ShareDescribeAssignment assignment)
    {
        var topicPartitions = new List<ShareGroupDescribeResponse.ShareTopicPartitions>(assignment.TopicPartitions.Count);
        foreach (var tp in assignment.TopicPartitions)
        {
            topicPartitions.Add(new ShareGroupDescribeResponse.ShareTopicPartitions
            {
                TopicId = tp.TopicId,
                TopicName = tp.TopicName,
                Partitions = [.. tp.Partitions],
            });
        }
        return new ShareGroupDescribeResponse.AssignmentInfo { TopicPartitions = topicPartitions };
    }

    // ── ShareFetch ──────────────────────────────────────────────────────────

    private static ShareFetchCommand ToShareFetchCommand(ShareFetchRequest r)
    {
        var topics = new List<ShareFetchTopic>(r.Topics.Count);
        foreach (var t in r.Topics)
        {
            var partitions = new List<ShareFetchPartition>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                partitions.Add(new ShareFetchPartition
                {
                    PartitionIndex = p.PartitionIndex,
                    AcknowledgementBatches = ToAckBatches(p.AcknowledgementBatches),
                });
            }
            topics.Add(new ShareFetchTopic { TopicId = t.TopicId, Partitions = partitions });
        }
        return new ShareFetchCommand
        {
            GroupId = r.GroupId,
            MemberId = r.MemberId,
            // Version 0 has no such field.
            MaxRecords = r.ApiVersion >= 1 ? r.MaxRecords : DefaultMaxRecords,
            MaxWaitMs = r.MaxWaitMs,
            MinBytes = r.MinBytes,
            Topics = topics,
            ShareSessionEpoch = r.ShareSessionEpoch,
            ForgottenTopics = [.. r.ForgottenTopicsData.Select(f => new ShareFetchTopic
            {
                TopicId = f.TopicId,
                Partitions = [.. f.Partitions.Select(p => new ShareFetchPartition { PartitionIndex = p, AcknowledgementBatches = [] })],
            })],
        };
    }

    private static IReadOnlyList<ShareAcknowledgementBatch> ToAckBatches(List<ShareFetchRequest.AcknowledgementBatch> batches)
    {
        var result = new List<ShareAcknowledgementBatch>(batches.Count);
        foreach (var b in batches)
        {
            result.Add(new ShareAcknowledgementBatch(b.FirstOffset, b.LastOffset, b.AcknowledgeTypes));
        }
        return result;
    }

    private ShareFetchResponse ToShareFetchResponse(ShareFetchResult result, ShareFetchRequest r, string? listener)
    {
        var leaders = new LeaderEndpoints(_leadership, listener);
        var responses = new List<ShareFetchResponse.ShareFetchableTopicResponse>(result.Responses.Count);
        foreach (var t in result.Responses)
        {
            var partitions = new List<ShareFetchResponse.PartitionData>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                var acquired = new List<ShareFetchResponse.AcquiredRecords>(p.AcquiredRecords.Count);
                foreach (var ar in p.AcquiredRecords)
                {
                    acquired.Add(new ShareFetchResponse.AcquiredRecords
                    {
                        FirstOffset = ar.FirstOffset,
                        LastOffset = ar.LastOffset,
                        DeliveryCount = ar.DeliveryCount,
                    });
                }
                if (p.CurrentLeader.LeaderId >= 0 && p.Status == ShareGroupErrorStatus.NotLeaderOrFollower)
                    leaders.Add(p.CurrentLeader.LeaderId);
                partitions.Add(new ShareFetchResponse.PartitionData
                {
                    PartitionIndex = p.PartitionIndex,
                    ErrorCode = ToErrorCode(p.Status),
                    AcknowledgeErrorCode = ToErrorCode(p.AcknowledgeStatus),
                    CurrentLeader = new ShareFetchResponse.LeaderIdAndEpoch { LeaderId = p.CurrentLeader.LeaderId, LeaderEpoch = p.CurrentLeader.LeaderEpoch },
                    Records = p.Records,
                    AcquiredRecords = acquired,
                });
            }
            responses.Add(new ShareFetchResponse.ShareFetchableTopicResponse { TopicId = t.TopicId, Partitions = partitions });
        }

        return new ShareFetchResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Status),
            Responses = responses,
            NodeEndpoints = leaders.As(static (id, endpoint) => new ShareFetchResponse.NodeEndpoint
            {
                NodeId = id, Host = endpoint.Host, Port = endpoint.Port, Rack = endpoint.Rack,
            }),
        };
    }

    // ── ShareAcknowledge ────────────────────────────────────────────────────

    private static ShareAcknowledgeCommand ToShareAcknowledgeCommand(ShareAcknowledgeRequest r)
    {
        var topics = new List<ShareAcknowledgeTopic>(r.Topics.Count);
        foreach (var t in r.Topics)
        {
            var partitions = new List<ShareAcknowledgePartition>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                partitions.Add(new ShareAcknowledgePartition
                {
                    PartitionIndex = p.PartitionIndex,
                    AcknowledgementBatches = ToAckBatches(p.AcknowledgementBatches),
                });
            }
            topics.Add(new ShareAcknowledgeTopic { TopicId = t.TopicId, Partitions = partitions });
        }
        return new ShareAcknowledgeCommand { GroupId = r.GroupId, MemberId = r.MemberId, Topics = topics, ShareSessionEpoch = r.ShareSessionEpoch };
    }

    private static IReadOnlyList<ShareAcknowledgementBatch> ToAckBatches(List<ShareAcknowledgeRequest.AcknowledgementBatch> batches)
    {
        var result = new List<ShareAcknowledgementBatch>(batches.Count);
        foreach (var b in batches)
        {
            result.Add(new ShareAcknowledgementBatch(b.FirstOffset, b.LastOffset, b.AcknowledgeTypes));
        }
        return result;
    }

    private ShareAcknowledgeResponse ToShareAcknowledgeResponse(ShareAcknowledgeResult result, ShareAcknowledgeRequest r, string? listener)
    {
        var leaders = new LeaderEndpoints(_leadership, listener);
        var responses = new List<ShareAcknowledgeResponse.ShareAcknowledgeTopicResponse>(result.Responses.Count);
        foreach (var t in result.Responses)
        {
            var partitions = new List<ShareAcknowledgeResponse.PartitionData>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                if (p.CurrentLeader.LeaderId >= 0 && p.Status == ShareGroupErrorStatus.NotLeaderOrFollower)
                    leaders.Add(p.CurrentLeader.LeaderId);
                partitions.Add(new ShareAcknowledgeResponse.PartitionData
                {
                    PartitionIndex = p.PartitionIndex,
                    ErrorCode = ToErrorCode(p.Status),
                    CurrentLeader = new ShareAcknowledgeResponse.LeaderIdAndEpoch { LeaderId = p.CurrentLeader.LeaderId, LeaderEpoch = p.CurrentLeader.LeaderEpoch },
                });
            }
            responses.Add(new ShareAcknowledgeResponse.ShareAcknowledgeTopicResponse { TopicId = t.TopicId, Partitions = partitions });
        }

        return new ShareAcknowledgeResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Status),
            Responses = responses,
            NodeEndpoints = leaders.As(static (id, endpoint) => new ShareAcknowledgeResponse.NodeEndpoint
            {
                NodeId = id, Host = endpoint.Host, Port = endpoint.Port, Rack = endpoint.Rack,
            }),
        };
    }

    // ── DescribeShareGroupOffsets ───────────────────────────────────────────

    private static DescribeShareOffsetsCommand ToDescribeOffsetsCommand(DescribeShareGroupOffsetsRequest r)
    {
        var groups = new List<DescribeShareOffsetsGroup>(r.Groups.Count);
        foreach (var g in r.Groups)
        {
            IReadOnlyList<DescribeShareOffsetsTopic>? topics = null;
            if (g.Topics != null)
            {
                var list = new List<DescribeShareOffsetsTopic>(g.Topics.Count);
                foreach (var t in g.Topics)
                {
                    list.Add(new DescribeShareOffsetsTopic { TopicName = t.TopicName, Partitions = t.Partitions });
                }
                topics = list;
            }
            groups.Add(new DescribeShareOffsetsGroup { GroupId = g.GroupId, Topics = topics });
        }
        return new DescribeShareOffsetsCommand(groups);
    }

    private static DescribeShareGroupOffsetsResponse ToDescribeOffsetsResponse(DescribeShareOffsetsResult result, DescribeShareGroupOffsetsRequest r)
    {
        var groups = new List<DescribeShareGroupOffsetsResponse.DescribeGroupResult>(result.Groups.Count);
        foreach (var g in result.Groups)
        {
            var topics = new List<DescribeShareGroupOffsetsResponse.DescribeTopicResult>(g.Topics.Count);
            foreach (var t in g.Topics)
            {
                var partitions = new List<DescribeShareGroupOffsetsResponse.DescribePartitionResult>(t.Partitions.Count);
                foreach (var p in t.Partitions)
                {
                    partitions.Add(new DescribeShareGroupOffsetsResponse.DescribePartitionResult
                    {
                        PartitionIndex = p.PartitionIndex,
                        StartOffset = p.StartOffset,
                        LeaderEpoch = p.LeaderEpoch,
                        Lag = p.Lag,
                        ErrorCode = ToErrorCode(p.Status),
                    });
                }
                topics.Add(new DescribeShareGroupOffsetsResponse.DescribeTopicResult { TopicName = t.TopicName, TopicId = t.TopicId, Partitions = partitions });
            }
            groups.Add(new DescribeShareGroupOffsetsResponse.DescribeGroupResult
            {
                GroupId = g.GroupId,
                Topics = topics,
                ErrorCode = ToErrorCode(g.Status),
                ErrorMessage = g.ErrorMessage,
            });
        }

        return new DescribeShareGroupOffsetsResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            Groups = groups,
        };
    }

    // ── AlterShareGroupOffsets ──────────────────────────────────────────────

    private static AlterShareOffsetsCommand ToAlterOffsetsCommand(AlterShareGroupOffsetsRequest r)
    {
        var topics = new List<AlterShareOffsetsTopic>(r.Topics.Count);
        foreach (var t in r.Topics)
        {
            var partitions = new List<AlterShareOffsetsPartition>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                partitions.Add(new AlterShareOffsetsPartition(p.PartitionIndex, p.StartOffset));
            }
            topics.Add(new AlterShareOffsetsTopic { TopicName = t.TopicName, Partitions = partitions });
        }
        return new AlterShareOffsetsCommand { GroupId = r.GroupId, Topics = topics };
    }

    private static AlterShareGroupOffsetsResponse ToAlterOffsetsResponse(AlterShareOffsetsResult result, AlterShareGroupOffsetsRequest r)
    {
        var responses = new List<AlterShareGroupOffsetsResponse.AlterTopicResult>(result.Responses.Count);
        foreach (var t in result.Responses)
        {
            var partitions = new List<AlterShareGroupOffsetsResponse.AlterPartitionResult>(t.Partitions.Count);
            foreach (var p in t.Partitions)
            {
                partitions.Add(new AlterShareGroupOffsetsResponse.AlterPartitionResult { PartitionIndex = p.PartitionIndex, ErrorCode = ToErrorCode(p.Status) });
            }
            responses.Add(new AlterShareGroupOffsetsResponse.AlterTopicResult { TopicName = t.TopicName, TopicId = t.TopicId, Partitions = partitions });
        }

        return new AlterShareGroupOffsetsResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Status),
            ErrorMessage = result.ErrorMessage,
            Responses = responses,
        };
    }

    // ── DeleteShareGroupOffsets ─────────────────────────────────────────────

    private static DeleteShareOffsetsCommand ToDeleteOffsetsCommand(DeleteShareGroupOffsetsRequest r)
    {
        var topics = new List<DeleteShareOffsetsTopic>(r.Topics.Count);
        foreach (var t in r.Topics)
        {
            topics.Add(new DeleteShareOffsetsTopic(t.TopicName));
        }
        return new DeleteShareOffsetsCommand { GroupId = r.GroupId, Topics = topics };
    }

    private static DeleteShareGroupOffsetsResponse ToDeleteOffsetsResponse(DeleteShareOffsetsResult result, DeleteShareGroupOffsetsRequest r)
    {
        var responses = new List<DeleteShareGroupOffsetsResponse.DeleteTopicResult>(result.Responses.Count);
        foreach (var t in result.Responses)
        {
            responses.Add(new DeleteShareGroupOffsetsResponse.DeleteTopicResult { TopicName = t.TopicName, TopicId = t.TopicId, ErrorCode = ToErrorCode(t.Status) });
        }

        return new DeleteShareGroupOffsetsResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Status),
            ErrorMessage = result.ErrorMessage,
            Responses = responses,
        };
    }
}
