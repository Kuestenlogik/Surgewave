using Kuestenlogik.Surgewave.Coordination.Streams;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Microsoft.Extensions.Logging;
using Heartbeat = Kuestenlogik.Surgewave.Protocol.Kafka.Requests.StreamsGroupHeartbeatResponse;
using Described = Kuestenlogik.Surgewave.Protocol.Kafka.Requests.StreamsGroupDescribeResponse;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Handler for streams group APIs (KIP-1071, KIP-1331): StreamsGroupHeartbeat, StreamsGroupDescribe and
/// StreamsGroupTopologyDescriptionUpdate. This is the Kafka-DTO &lt;-&gt; neutral ADAPTER for
/// <see cref="IStreamsGroupCoordinator"/> (#59): it decodes the wire request into a neutral command, calls the
/// protocol-agnostic coordinator, and re-encodes the neutral result into the wire response. Whose group it is, the
/// coordinator answers itself.
/// </summary>
public sealed class StreamsGroupApiHandler : IKafkaRequestHandler
{
    private readonly IStreamsGroupCoordinator _coordinator;
    private readonly ILogger<StreamsGroupApiHandler> _logger;

    /// <inheritdoc/>
    public IEnumerable<ApiKey> SupportedApiKeys =>
    [
        ApiKey.StreamsGroupHeartbeat,
        ApiKey.StreamsGroupDescribe,
        ApiKey.StreamsGroupTopologyDescriptionUpdate,
    ];

    /// <summary>Creates the handler of the streams group requests.</summary>
    public StreamsGroupApiHandler(
        IStreamsGroupCoordinator coordinator,
        ILogger<StreamsGroupApiHandler> logger)
    {
        _coordinator = coordinator;
        _logger = logger;
    }

    /// <inheritdoc/>
    public async Task<KafkaResponse> HandleAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken) => request switch
    {
        StreamsGroupHeartbeatRequest r => ToHeartbeatResponse(
            await _coordinator.HeartbeatAsync(ToHeartbeatCommand(r, context.ConnectionState.ClientHost), cancellationToken).ConfigureAwait(false), r),
        StreamsGroupDescribeRequest r => new Described
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            Groups = [.. _coordinator.Describe(r.GroupIds).Select(d => ToDescribedGroup(d, r.IncludeTopologyDescription))],
        },
        StreamsGroupTopologyDescriptionUpdateRequest r => ToUpdateResponse(_coordinator.UpdateTopologyDescription(
            new StreamsTopologyDescriptionCommand(r.GroupId, r.MemberId, r.TopologyEpoch, ToDescription(r.TopologyDescription))), r),
        _ => throw new NotSupportedException($"Request type {request.ApiKey} not supported by StreamsGroupApiHandler"),
    };

    private static ErrorCode ToErrorCode(StreamsGroupErrorStatus status) => status switch
    {
        StreamsGroupErrorStatus.None => ErrorCode.None,
        StreamsGroupErrorStatus.NotCoordinator => ErrorCode.NotCoordinator,
        StreamsGroupErrorStatus.CoordinatorLoadInProgress => ErrorCode.CoordinatorLoadInProgress,
        StreamsGroupErrorStatus.CoordinatorNotAvailable => ErrorCode.CoordinatorNotAvailable,
        StreamsGroupErrorStatus.InvalidRequest => ErrorCode.InvalidRequest,
        StreamsGroupErrorStatus.GroupNotFound => ErrorCode.GroupIdNotFound,
        StreamsGroupErrorStatus.UnknownMember => ErrorCode.UnknownMemberId,
        StreamsGroupErrorStatus.FencedEpoch => ErrorCode.FencedMemberEpoch,
        StreamsGroupErrorStatus.UnreleasedInstanceId => ErrorCode.UnreleasedInstanceId,
        StreamsGroupErrorStatus.FencedInstanceId => ErrorCode.FencedInstanceId,
        StreamsGroupErrorStatus.InvalidTopology => ErrorCode.StreamsInvalidTopology,
        StreamsGroupErrorStatus.InvalidTopologyEpoch => ErrorCode.StreamsInvalidTopologyEpoch,
        _ => ErrorCode.Unknown,
    };

    // ── Heartbeat: wire -> neutral -> wire ──────────────────────────────────

    private static StreamsHeartbeatCommand ToHeartbeatCommand(StreamsGroupHeartbeatRequest r, string clientHost) => new()
    {
        GroupId = r.GroupId,
        MemberId = r.MemberId,
        MemberEpoch = r.MemberEpoch,
        ClientId = r.ClientId,
        ClientHost = clientHost,
        InstanceId = r.InstanceId,
        RackId = r.RackId,
        RebalanceTimeoutMs = r.RebalanceTimeoutMs,
        Topology = r.Topology is { } topology
            ? new StreamsTopology(topology.Epoch, [.. topology.Subtopologies.Select(ToSubtopology)])
            : null,
        ActiveTasks = ToTasks(r.ActiveTasks),
        StandbyTasks = ToTasks(r.StandbyTasks),
        WarmupTasks = ToTasks(r.WarmupTasks),
        ProcessId = r.ProcessId,
        UserEndpoint = r.UserEndpoint is { } endpoint ? new StreamsEndpoint(endpoint.Host, endpoint.Port) : null,
        ClientTags = r.ClientTags is { } tags ? [.. tags.Select(t => KeyValuePair.Create(t.Key, t.Value))] : null,
        TaskOffsets = ToOffsets(r.TaskOffsets),
        TaskEndOffsets = ToOffsets(r.TaskEndOffsets),
        ShutdownApplication = r.ShutdownApplication,
        EndpointInformationEpoch = r.EndpointInformationEpoch,
        KnowsVersion1 = r.ApiVersion >= 1,
    };

    private static StreamsSubtopology ToSubtopology(StreamsGroupHeartbeatRequest.SubtopologyInfo s) => new(s.SubtopologyId, s.SourceTopics)
    {
        SourceTopicRegex = s.SourceTopicRegex,
        StateChangelogTopics = [.. s.StateChangelogTopics.Select(ToTopic)],
        RepartitionSinkTopics = s.RepartitionSinkTopics,
        RepartitionSourceTopics = [.. s.RepartitionSourceTopics.Select(ToTopic)],
        CopartitionGroups = [.. s.CopartitionGroups.Select(g => new StreamsCopartitionGroup(g.SourceTopics, g.RepartitionSourceTopics))],
    };

    private static StreamsTopicInfo ToTopic(StreamsGroupHeartbeatRequest.TopicInfo t)
        => new(t.Name, t.Partitions, t.ReplicationFactor, [.. t.TopicConfigs.Select(c => KeyValuePair.Create(c.Key, c.Value))]);

    private static List<StreamsTaskAssignment>? ToTasks(List<StreamsGroupHeartbeatRequest.TaskIds>? tasks)
        => tasks is null ? null : [.. tasks.Select(t => new StreamsTaskAssignment(t.SubtopologyId, t.Partitions))];

    private static List<StreamsTaskOffset>? ToOffsets(List<StreamsGroupHeartbeatRequest.TaskOffsetInfo>? offsets)
        => offsets is null ? null : [.. offsets.Select(o => new StreamsTaskOffset(o.SubtopologyId, o.Partition, o.Offset))];

    private static Heartbeat ToHeartbeatResponse(StreamsHeartbeatResult result, StreamsGroupHeartbeatRequest r) => new()
    {
        CorrelationId = r.CorrelationId,
        ApiVersion = r.ApiVersion,
        ErrorCode = ToErrorCode(result.Error),
        ErrorMessage = result.ErrorMessage,
        MemberId = result.MemberId,
        MemberEpoch = result.MemberEpoch,
        HeartbeatIntervalMs = result.HeartbeatIntervalMs,
        AcceptableRecoveryLag = result.AcceptableRecoveryLag,
        TaskOffsetIntervalMs = result.TaskOffsetIntervalMs,
        Status = result.Statuses.Count == 0
            ? null
            : [.. result.Statuses.Select(s => new Heartbeat.StatusInfo { StatusCode = (sbyte)s.Code, StatusDetail = s.Detail })],
        ActiveTasks = ToHeartbeatTasks(result.ActiveTasks),
        StandbyTasks = ToHeartbeatTasks(result.StandbyTasks),
        WarmupTasks = ToHeartbeatTasks(result.WarmupTasks),
        TopologyDescriptionRequired = result.TopologyDescriptionRequired,
        EndpointInformationEpoch = result.EndpointInformationEpoch,
        PartitionsByUserEndpoint = result.PartitionsByUserEndpoint is not { } endpoints
            ? null
            : [.. endpoints.Select(e => new Heartbeat.EndpointToPartitionsInfo
            {
                UserEndpoint = new Heartbeat.EndpointInfo { Host = e.Endpoint.Host, Port = (ushort)e.Endpoint.Port },
                ActivePartitions = ToTopicPartitions(e.Active),
                StandbyPartitions = ToTopicPartitions(e.Standby),
            })],
    };

    // Null is "not changed" and an empty list "none", here as on the wire.
    private static List<Heartbeat.TaskIds>? ToHeartbeatTasks(IReadOnlyList<StreamsTaskAssignment>? tasks)
        => tasks is null ? null : [.. tasks.Select(t => new Heartbeat.TaskIds { SubtopologyId = t.SubtopologyId, Partitions = [.. t.Partitions] })];

    private static List<Heartbeat.TopicPartition> ToTopicPartitions(IReadOnlyList<StreamsTopicPartitions> topics)
        => [.. topics.Select(t => new Heartbeat.TopicPartition { Topic = t.Topic, Partitions = [.. t.Partitions] })];

    // ── Describe: neutral -> wire ───────────────────────────────────────────

    private static Described.DescribedGroup ToDescribedGroup(StreamsGroupDescription d, bool withDescription)
    {
        if (d.Error != StreamsGroupErrorStatus.None)
        {
            return new Described.DescribedGroup
            {
                ErrorCode = ToErrorCode(d.Error),
                ErrorMessage = d.Error switch
                {
                    StreamsGroupErrorStatus.GroupNotFound => $"Group {d.GroupId} not found.",
                    StreamsGroupErrorStatus.NotCoordinator => $"This broker does not coordinate group {d.GroupId}.",
                    _ => null,
                },
                GroupId = d.GroupId,
                GroupState = string.Empty,
                Members = [],
            };
        }

        return new Described.DescribedGroup
        {
            GroupId = d.GroupId,
            GroupState = d.Phase.ToString(),
            GroupEpoch = d.GroupEpoch,
            AssignmentEpoch = d.AssignmentEpoch,
            Topology = d.Topology is { } topology
                ? new Described.TopologyInfo { Epoch = topology.Epoch, Subtopologies = [.. topology.Subtopologies.Select(ToDescribedSubtopology)] }
                : null,
            Members = [.. d.Members.Select(ToDescribedMember)],
            TopologyDescription = withDescription && d.TopologyDescription is { } description ? ToWire(description) : null,
            TopologyDescriptionStatus = (withDescription, d.TopologyDescription) switch
            {
                (false, _) => Described.TopologyDescriptionStatus.NotRequested,
                (true, null) => Described.TopologyDescriptionStatus.NotStored,
                _ => Described.TopologyDescriptionStatus.Available,
            },
            AssignorName = d.AssignorName,
        };
    }

    private static Described.SubtopologyInfo ToDescribedSubtopology(StreamsSubtopology s) => new()
    {
        SubtopologyId = s.SubtopologyId,
        SourceTopics = [.. s.SourceTopics],
        RepartitionSinkTopics = [.. s.RepartitionSinkTopics],
        StateChangelogTopics = [.. s.StateChangelogTopics.Select(ToDescribedTopic)],
        RepartitionSourceTopics = [.. s.RepartitionSourceTopics.Select(ToDescribedTopic)],
    };

    private static Described.TopicInfo ToDescribedTopic(StreamsTopicInfo t) => new()
    {
        Name = t.Name,
        Partitions = t.Partitions,
        ReplicationFactor = t.ReplicationFactor,
        TopicConfigs = ToPairs(t.Configs),
    };

    private static List<Described.KeyValuePairInfo> ToPairs(IReadOnlyList<KeyValuePair<string, string>> pairs)
        => [.. pairs.Select(p => new Described.KeyValuePairInfo { Key = p.Key, Value = p.Value })];

    private static Described.Member ToDescribedMember(StreamsGroupMemberDescription m) => new()
    {
        MemberId = m.MemberId,
        MemberEpoch = m.MemberEpoch,
        InstanceId = m.InstanceId,
        RackId = m.RackId,
        ClientId = m.ClientId ?? string.Empty,
        ClientHost = m.ClientHost ?? string.Empty,
        TopologyEpoch = m.TopologyEpoch,
        ProcessId = m.ProcessId ?? string.Empty,
        UserEndpoint = m.UserEndpoint is { } endpoint ? new Described.EndpointInfo { Host = endpoint.Host, Port = (ushort)endpoint.Port } : null,
        ClientTags = ToPairs(m.ClientTags),
        TaskOffsets = ToDescribedOffsets(m.TaskOffsets),
        TaskEndOffsets = ToDescribedOffsets(m.TaskEndOffsets),
        Assignment = ToDescribedTasks(m.ActiveTasks, m.StandbyTasks),
        TargetAssignment = ToDescribedTasks(m.TargetActiveTasks, m.TargetStandbyTasks),
    };

    private static List<Described.TaskOffsetInfo> ToDescribedOffsets(IReadOnlyList<StreamsTaskOffset> offsets)
        => [.. offsets.Select(o => new Described.TaskOffsetInfo { SubtopologyId = o.SubtopologyId, Partition = o.Partition, Offset = o.Offset })];

    private static Described.AssignmentInfo ToDescribedTasks(IReadOnlyList<StreamsTaskAssignment> active, IReadOnlyList<StreamsTaskAssignment> standby)
    {
        return new Described.AssignmentInfo { ActiveTasks = Tasks(active), StandbyTasks = Tasks(standby), WarmupTasks = [] };

        static List<Described.TaskIds> Tasks(IReadOnlyList<StreamsTaskAssignment> tasks)
            => [.. tasks.Select(t => new Described.TaskIds { SubtopologyId = t.SubtopologyId, Partitions = [.. t.Partitions] })];
    }

    // ── The topology's description: wire <-> neutral ────────────────────────

    private static StreamsGroupTopologyDescriptionUpdateResponse ToUpdateResponse(
        StreamsTopologyDescriptionResult result, StreamsGroupTopologyDescriptionUpdateRequest r) => new()
        {
            CorrelationId = r.CorrelationId,
            ApiVersion = r.ApiVersion,
            ErrorCode = ToErrorCode(result.Error),
            ErrorMessage = result.ErrorMessage,
        };

    private static StreamsTopologyDescription ToDescription(StreamsTopologyDescriptionData d) => new(
        [.. d.Subtopologies.Select(s => new StreamsTopologySubtopologyNodes(s.SubtopologyId, [.. s.Nodes.Select(ToNode)]))],
        [.. d.GlobalStores.Select(g => new StreamsTopologyGlobalStore(ToNode(g.Source), ToNode(g.Processor)))]);

    private static StreamsTopologyNode ToNode(StreamsTopologyDescriptionData.Node n)
        => new(n.Name, (StreamsTopologyNodeType)n.NodeType, n.SourceTopics, n.SinkTopic, n.Stores, n.Successors);

    private static StreamsTopologyDescriptionData ToWire(StreamsTopologyDescription d) => new()
    {
        Subtopologies = [.. d.Subtopologies.Select(s => new StreamsTopologyDescriptionData.Subtopology
        {
            SubtopologyId = s.SubtopologyId,
            Nodes = [.. s.Nodes.Select(ToWire)],
        })],
        GlobalStores = [.. d.GlobalStores.Select(g => new StreamsTopologyDescriptionData.GlobalStore { Source = ToWire(g.Source), Processor = ToWire(g.Processor) })],
    };

    private static StreamsTopologyDescriptionData.Node ToWire(StreamsTopologyNode n) => new()
    {
        Name = n.Name,
        NodeType = (sbyte)n.Type,
        SourceTopics = [.. n.SourceTopics],
        SinkTopic = n.SinkTopic,
        Stores = [.. n.Stores],
        Successors = [.. n.Successors],
    };
}
