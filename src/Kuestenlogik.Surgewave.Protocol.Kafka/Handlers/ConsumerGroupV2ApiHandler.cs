using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Handler for consumer group v2 APIs (KIP-848): ConsumerGroupHeartbeat, ConsumerGroupDescribe.
/// This is the Kafka-DTO &lt;-&gt; neutral ADAPTER for <see cref="IConsumerGroupV2Coordinator"/> (#59):
/// it decodes the wire request into a neutral command, calls the protocol-agnostic coordinator,
/// and re-encodes the neutral result (CorrelationId/ApiVersion echo, fence-status -> ErrorCode,
/// phase -> group-state string, the null-means-unchanged empty-assignment convention, the ""/"*"
/// wire defaults). The coordinator no longer references any Kafka type; this is the piece that
/// moves into the Kafka protocol plugin later.
/// </summary>
public sealed class ConsumerGroupV2ApiHandler : IKafkaRequestHandler
{
    private readonly IConsumerGroupV2Coordinator _coordinator;
    private readonly Func<Guid, string?> _topicName;
    private readonly ILogger<ConsumerGroupV2ApiHandler> _logger;

    // Everything is local until a cluster sets the locator: a broker on its own coordinates every group.
    private ICoordinatorLocator? _coordinators;

    /// <summary>Sets who coordinates which group; another broker's group is answered NOT_COORDINATOR (#204).</summary>
    public void SetCoordinatorLocator(ICoordinatorLocator coordinators) => _coordinators = coordinators;

    private bool IsLocal(string groupId) => _coordinators?.IsLocal(CoordinatorKind.Group, groupId) ?? true;

    /// <inheritdoc/>
    public IEnumerable<ApiKey> SupportedApiKeys =>
    [
        ApiKey.ConsumerGroupHeartbeat,
        ApiKey.ConsumerGroupDescribe
    ];

    /// <param name="coordinator">The coordinator the calls go to.</param>
    /// <param name="topicName">Resolves a topic id to its name; ConsumerGroupDescribe reports both.</param>
    /// <param name="logger">Receives what is worth logging.</param>
    public ConsumerGroupV2ApiHandler(
        IConsumerGroupV2Coordinator coordinator,
        Func<Guid, string?> topicName,
        ILogger<ConsumerGroupV2ApiHandler> logger)
    {
        _coordinator = coordinator;
        _topicName = topicName;
        _logger = logger;
    }

    /// <inheritdoc/>
    public async Task<KafkaResponse> HandleAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        KafkaResponse response = request switch
        {
            ConsumerGroupHeartbeatRequest r when !IsLocal(r.GroupId) => new ConsumerGroupHeartbeatResponse
            {
                CorrelationId = r.CorrelationId,
                ApiVersion = r.ApiVersion,
                ErrorCode = ErrorCode.NotCoordinator,
                ErrorMessage = $"This broker does not coordinate group {r.GroupId}.",
                MemberId = r.MemberId,
                MemberEpoch = r.MemberEpoch,
            },
            ConsumerGroupHeartbeatRequest r => ToHeartbeatResponse(await _coordinator.HeartbeatAsync(ToHeartbeatCommand(r), cancellationToken), r),
            ConsumerGroupDescribeRequest r => DescribeHere(r),
            _ => throw new NotSupportedException($"Request type {request.ApiKey} not supported by ConsumerGroupV2ApiHandler")
        };

        return response;
    }

    // ── Heartbeat: wire -> neutral -> wire ──────────────────────────────────

    private static ConsumerHeartbeatCommand ToHeartbeatCommand(ConsumerGroupHeartbeatRequest r)
    {
        IReadOnlyList<ConsumerTopicPartitions>? owned = null;
        if (r.TopicPartitions != null)
        {
            var list = new List<ConsumerTopicPartitions>(r.TopicPartitions.Count);
            foreach (var a in r.TopicPartitions)
            {
                list.Add(new ConsumerTopicPartitions(a.TopicId, a.Partitions));
            }
            owned = list;
        }

        return new ConsumerHeartbeatCommand
        {
            GroupId = r.GroupId,
            MemberId = r.MemberId,
            MemberEpoch = r.MemberEpoch,
            ClientId = r.ClientId,
            InstanceId = r.InstanceId,
            RackId = r.RackId,
            RebalanceTimeoutMs = r.RebalanceTimeoutMs,
            ServerAssignor = r.ServerAssignor,
            SubscribedTopicNames = r.SubscribedTopicNames,
            OwnedTopicPartitions = owned,
        };
    }

    private static ConsumerGroupHeartbeatResponse ToHeartbeatResponse(ConsumerHeartbeatResult result, ConsumerGroupHeartbeatRequest r)
        => new()
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Status),
            MemberId = result.MemberId,
            MemberEpoch = result.MemberEpoch,
            HeartbeatIntervalMs = result.HeartbeatIntervalMs,
            MemberAssignment = ToHeartbeatAssignment(result.Assignment),
        };

    // Wire convention: null == "no assignment"; the neutral result uses an empty list.
    private static ConsumerGroupHeartbeatResponse.Assignment? ToHeartbeatAssignment(IReadOnlyList<ConsumerTopicPartitions> assignment)
    {
        if (assignment.Count == 0) return null;
        var topicPartitions = new List<ConsumerGroupHeartbeatResponse.TopicPartitions>(assignment.Count);
        foreach (var t in assignment)
        {
            topicPartitions.Add(new ConsumerGroupHeartbeatResponse.TopicPartitions { TopicId = t.TopicId, Partitions = [.. t.Partitions] });
        }
        return new ConsumerGroupHeartbeatResponse.Assignment { TopicPartitions = topicPartitions };
    }

    private static ErrorCode ToErrorCode(ConsumerGroupFenceStatus status) => status switch
    {
        ConsumerGroupFenceStatus.Ok => ErrorCode.None,
        ConsumerGroupFenceStatus.UnknownMember => ErrorCode.UnknownMemberId,
        ConsumerGroupFenceStatus.StaleEpoch => ErrorCode.StaleMemberEpoch,
        ConsumerGroupFenceStatus.FencedEpoch => ErrorCode.FencedMemberEpoch,
        ConsumerGroupFenceStatus.UnsupportedAssignor => ErrorCode.UnsupportedAssignor,
        ConsumerGroupFenceStatus.NotCoordinator => ErrorCode.NotCoordinator,
        ConsumerGroupFenceStatus.CoordinatorLoadInProgress => ErrorCode.CoordinatorLoadInProgress,
        ConsumerGroupFenceStatus.CoordinatorNotAvailable => ErrorCode.CoordinatorNotAvailable,
        // NotAV2Group is offset-path only; never reaches the heartbeat response.
        _ => ErrorCode.None,
    };

    // ── Describe: neutral -> wire ───────────────────────────────────────────

    /// <summary>ConsumerGroupDescribe: this broker describes its own groups, NOT_COORDINATOR for the rest, in order.</summary>
    private ConsumerGroupDescribeResponse DescribeHere(ConsumerGroupDescribeRequest r)
    {
        var described = ToDescribeResponse(_coordinator.Describe([.. r.GroupIds.Where(IsLocal)]), r).Groups
            .ToDictionary(g => g.GroupId, StringComparer.Ordinal);

        return new ConsumerGroupDescribeResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            Groups = [.. r.GroupIds.Select(id => described.TryGetValue(id, out var group)
                ? group
                : new ConsumerGroupDescribeResponse.DescribedGroup
                {
                    ErrorCode = ErrorCode.NotCoordinator,
                    ErrorMessage = $"This broker does not coordinate group {id}.",
                    GroupId = id,
                    GroupState = string.Empty,
                    AssignorName = string.Empty,
                    Members = [],
                })],
        };
    }

    private ConsumerGroupDescribeResponse ToDescribeResponse(IReadOnlyList<ConsumerGroupDescription> descriptions, ConsumerGroupDescribeRequest r)
    {
        var groups = new List<ConsumerGroupDescribeResponse.DescribedGroup>(descriptions.Count);
        foreach (var d in descriptions)
        {
            if (d.Status == ConsumerGroupDescribeStatus.GroupNotFound)
            {
                // GROUP_ID_NOT_FOUND, as Kafka answers for an unknown or a classic group. A Java admin client
                // falls back to DescribeGroups on exactly this code; INVALID_GROUP_ID failed `describe` of
                // every classic group.
                groups.Add(new ConsumerGroupDescribeResponse.DescribedGroup
                {
                    ErrorCode = ErrorCode.GroupIdNotFound,
                    ErrorMessage = $"Group {d.GroupId} not found.",
                    GroupId = d.GroupId,
                    GroupState = "",
                    AssignorName = "range",
                    Members = [],
                });
                continue;
            }

            var members = new List<ConsumerGroupDescribeResponse.Member>(d.Members.Count);
            foreach (var m in d.Members)
            {
                members.Add(new ConsumerGroupDescribeResponse.Member
                {
                    MemberId = m.MemberId,
                    InstanceId = m.InstanceId,
                    RackId = m.RackId,
                    MemberEpoch = m.MemberEpoch,
                    ClientId = m.ClientId ?? "",
                    ClientHost = m.ClientHost ?? "*",
                    SubscribedTopicNames = [.. m.SubscribedTopicNames],
                    SubscribedTopicRegex = null,
                    MemberAssignment = ToDescribeAssignment(m.MemberAssignment),
                    TargetAssignment = ToDescribeAssignment(m.TargetAssignment),
                    MemberType = 1, // a consumer member: it joined over ConsumerGroupHeartbeat (KIP-848)
                });
            }

            groups.Add(new ConsumerGroupDescribeResponse.DescribedGroup
            {
                ErrorCode = ErrorCode.None,
                GroupId = d.GroupId,
                GroupState = ToGroupState(d.Phase),
                GroupEpoch = d.GroupEpoch,
                AssignmentEpoch = d.AssignmentEpoch,
                AssignorName = d.AssignorName,
                Members = members,
            });
        }

        return new ConsumerGroupDescribeResponse
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            Groups = groups,
        };
    }

    private static string ToGroupState(ConsumerGroupPhase phase) => phase switch
    {
        ConsumerGroupPhase.Empty => "Empty",
        ConsumerGroupPhase.Stable => "Stable",
        _ => "Reconciling",
    };

    private ConsumerGroupDescribeResponse.Assignment ToDescribeAssignment(IReadOnlyList<ConsumerTopicPartitions> assignment)
    {
        var topicPartitions = new List<ConsumerGroupDescribeResponse.TopicPartitions>(assignment.Count);
        foreach (var t in assignment)
        {
            topicPartitions.Add(new ConsumerGroupDescribeResponse.TopicPartitions
            {
                TopicId = t.TopicId,
                TopicName = _topicName(t.TopicId) ?? string.Empty,
                Partitions = [.. t.Partitions],
            });
        }
        return new ConsumerGroupDescribeResponse.Assignment { TopicPartitions = topicPartitions };
    }
}
