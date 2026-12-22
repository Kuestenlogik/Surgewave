namespace Kuestenlogik.Surgewave.Coordination.Streams;

/// <summary>What became of a streams group request (KIP-1071), protocol-neutral.</summary>
public enum StreamsGroupErrorStatus
{
    None,

    /// <summary>Another broker coordinates the group.</summary>
    NotCoordinator,

    /// <summary>This broker has taken the group over and is reading it.</summary>
    CoordinatorLoadInProgress,

    /// <summary>The group's change could not be made durable now.</summary>
    CoordinatorNotAvailable,

    /// <summary>The request is not one the protocol allows; the message says why.</summary>
    InvalidRequest,

    /// <summary>No such streams group.</summary>
    GroupNotFound,

    /// <summary>The group does not have the member.</summary>
    UnknownMember,

    /// <summary>The member's epoch is not the one it was given: it gives its tasks up and joins again.</summary>
    FencedEpoch,

    /// <summary>The instance id belongs to another member of the group, which has not left.</summary>
    UnreleasedInstanceId,

    /// <summary>The instance id is another member's by now.</summary>
    FencedInstanceId,

    /// <summary>The topology cannot be run: a loop of repartition topics, or a subtopology without sources.</summary>
    InvalidTopology,

    /// <summary>The topology differs from the group's of the same epoch.</summary>
    InvalidTopologyEpoch,
}

/// <summary>Neutral lifecycle phase of a streams group, as Kafka names its states.</summary>
public enum StreamsGroupPhase
{
    Empty,

    /// <summary>The topics of the topology are not all there yet, or do not fit together.</summary>
    NotReady,

    /// <summary>Members are on their way to the group's current assignment.</summary>
    Reconciling,

    Stable,
}

/// <summary>What a member is told about its group with a heartbeat; the values are Kafka's.</summary>
public enum StreamsGroupStatusCode
{
    StaleTopology = 0,
    MissingSourceTopics = 1,
    IncorrectlyPartitionedTopics = 2,
    MissingInternalTopics = 3,
    ShutdownApplication = 4,
    AssignmentDelayed = 5,
    MissingClientTags = 6,
}

/// <summary>A status of the group, with the detail for a person.</summary>
public sealed record StreamsGroupStatusInfo(StreamsGroupStatusCode Code, string Detail);

/// <summary>A task assignment: a subtopology plus the partitions of its source topics to process.</summary>
public sealed record StreamsTaskAssignment(string SubtopologyId, IReadOnlyList<int> Partitions);

/// <summary>How far a task's changelog was read, or how long it is.</summary>
public sealed record StreamsTaskOffset(string SubtopologyId, int Partition, long Offset);

/// <summary>Where a Streams instance answers interactive queries.</summary>
public sealed record StreamsEndpoint(string Host, int Port);

/// <summary>An internal topic of a topology: a repartition topic, or the changelog of a state store.</summary>
/// <param name="Partitions">0 where the group decides.</param>
/// <param name="ReplicationFactor">0 for the broker's default.</param>
public sealed record StreamsTopicInfo(
    string Name, int Partitions, short ReplicationFactor, IReadOnlyList<KeyValuePair<string, string>> Configs);

/// <summary>
/// Source topics of a subtopology that need the same number of partitions, as indexes into its
/// <see cref="StreamsSubtopology.SourceTopics"/> and <see cref="StreamsSubtopology.RepartitionSourceTopics"/>.
/// </summary>
public sealed record StreamsCopartitionGroup(IReadOnlyList<short> SourceTopics, IReadOnlyList<short> RepartitionSourceTopics);

/// <summary>A subtopology of a streams application: the topics it reads and those it needs.</summary>
public sealed record StreamsSubtopology(string SubtopologyId, IReadOnlyList<string> SourceTopics)
{
    /// <summary>Patterns of source topics; Kafka refuses them, as this broker does.</summary>
    public IReadOnlyList<string> SourceTopicRegex { get; init; } = [];
    public IReadOnlyList<StreamsTopicInfo> StateChangelogTopics { get; init; } = [];
    public IReadOnlyList<string> RepartitionSinkTopics { get; init; } = [];
    public IReadOnlyList<StreamsTopicInfo> RepartitionSourceTopics { get; init; } = [];
    public IReadOnlyList<StreamsCopartitionGroup> CopartitionGroups { get; init; } = [];
}

/// <summary>A streams application's topology: its epoch plus its subtopologies.</summary>
public sealed record StreamsTopology(int Epoch, IReadOnlyList<StreamsSubtopology> Subtopologies);

/// <summary>Neutral StreamsGroupHeartbeat request. What is null has not changed since the member's last heartbeat.</summary>
public sealed record StreamsHeartbeatCommand
{
    public required string GroupId { get; init; }
    public required string MemberId { get; init; }

    /// <summary>0 to join, -1 to leave, -2 for a static member that will be back.</summary>
    public int MemberEpoch { get; init; }
    public string? ClientId { get; init; }
    public string? ClientHost { get; init; }
    public string? InstanceId { get; init; }
    public string? RackId { get; init; }

    /// <summary>How long the member may take to give tasks up; -1 where unchanged.</summary>
    public int RebalanceTimeoutMs { get; init; } = -1;

    /// <summary>Only with a join.</summary>
    public StreamsTopology? Topology { get; init; }
    public IReadOnlyList<StreamsTaskAssignment>? ActiveTasks { get; init; }
    public IReadOnlyList<StreamsTaskAssignment>? StandbyTasks { get; init; }
    public IReadOnlyList<StreamsTaskAssignment>? WarmupTasks { get; init; }
    public string? ProcessId { get; init; }
    public StreamsEndpoint? UserEndpoint { get; init; }
    public IReadOnlyList<KeyValuePair<string, string>>? ClientTags { get; init; }
    public IReadOnlyList<StreamsTaskOffset>? TaskOffsets { get; init; }
    public IReadOnlyList<StreamsTaskOffset>? TaskEndOffsets { get; init; }

    /// <summary>The member asks for the whole application to stop.</summary>
    public bool ShutdownApplication { get; init; }

    /// <summary>The epoch of the endpoint information the member has.</summary>
    public int EndpointInformationEpoch { get; init; }

    /// <summary>
    /// Whether the client knows what came with version 1 of the request: the status
    /// <see cref="StreamsGroupStatusCode.MissingClientTags"/>, on which an older one throws, and the topology description.
    /// </summary>
    public bool KnowsVersion1 { get; init; }
}

/// <summary>The partitions a member of the group has for a topic.</summary>
public sealed record StreamsTopicPartitions(string Topic, IReadOnlyList<int> Partitions);

/// <summary>What the instance behind an endpoint can be asked for.</summary>
public sealed record StreamsEndpointPartitions(
    StreamsEndpoint Endpoint, IReadOnlyList<StreamsTopicPartitions> Active, IReadOnlyList<StreamsTopicPartitions> Standby);

/// <summary>Neutral StreamsGroupHeartbeat result.</summary>
public sealed record StreamsHeartbeatResult
{
    public StreamsGroupErrorStatus Error { get; init; }
    public string? ErrorMessage { get; init; }
    public required string MemberId { get; init; }
    public int MemberEpoch { get; init; }
    public int HeartbeatIntervalMs { get; init; }
    public long AcceptableRecoveryLag { get; init; }
    public int TaskOffsetIntervalMs { get; init; }
    public IReadOnlyList<StreamsGroupStatusInfo> Statuses { get; init; } = [];

    /// <summary>The member's active tasks, null when they did not change.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? ActiveTasks { get; init; }

    /// <summary>The member's standby tasks, null when they did not change.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? StandbyTasks { get; init; }

    /// <summary>The member's warm-up tasks, null when they did not change; this broker gives none.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? WarmupTasks { get; init; }

    public int EndpointInformationEpoch { get; init; }

    /// <summary>Who has which partitions, null when the member knows.</summary>
    public IReadOnlyList<StreamsEndpointPartitions>? PartitionsByUserEndpoint { get; init; }

    /// <summary>The broker lacks the description of the topology and asks the member for it.</summary>
    public bool TopologyDescriptionRequired { get; init; }
}

/// <summary>A node of a topology as a client describes it (KIP-1331).</summary>
public sealed record StreamsTopologyNode(
    string Name, StreamsTopologyNodeType Type, IReadOnlyList<string> SourceTopics, string? SinkTopic,
    IReadOnlyList<string> Stores, IReadOnlyList<string> Successors);

/// <summary>The kinds of node; the values are Kafka's.</summary>
public enum StreamsTopologyNodeType
{
    None = 0,
    Source = 1,
    Processor = 2,
    Sink = 3,
}

/// <summary>The nodes of a subtopology.</summary>
public sealed record StreamsTopologySubtopologyNodes(string SubtopologyId, IReadOnlyList<StreamsTopologyNode> Nodes);

/// <summary>A global store: what feeds it, and what fills it.</summary>
public sealed record StreamsTopologyGlobalStore(StreamsTopologyNode Source, StreamsTopologyNode Processor);

/// <summary>The description of a topology, for a person or a tool to look at (KIP-1331).</summary>
public sealed record StreamsTopologyDescription(
    IReadOnlyList<StreamsTopologySubtopologyNodes> Subtopologies, IReadOnlyList<StreamsTopologyGlobalStore> GlobalStores);

/// <summary>A member hands in the description of the group's topology (KIP-1331).</summary>
public sealed record StreamsTopologyDescriptionCommand(
    string GroupId, string MemberId, int TopologyEpoch, StreamsTopologyDescription Description);

/// <summary>What became of it.</summary>
public sealed record StreamsTopologyDescriptionResult(StreamsGroupErrorStatus Error, string? ErrorMessage = null);

/// <summary>A streams group member in a neutral Describe result.</summary>
public sealed record StreamsGroupMemberDescription
{
    public required string MemberId { get; init; }
    public int MemberEpoch { get; init; }
    public string? InstanceId { get; init; }
    public string? RackId { get; init; }
    public string? ClientId { get; init; }
    public string? ClientHost { get; init; }
    public int TopologyEpoch { get; init; }
    public string? ProcessId { get; init; }
    public StreamsEndpoint? UserEndpoint { get; init; }
    public IReadOnlyList<KeyValuePair<string, string>> ClientTags { get; init; } = [];
    public IReadOnlyList<StreamsTaskOffset> TaskOffsets { get; init; } = [];
    public IReadOnlyList<StreamsTaskOffset> TaskEndOffsets { get; init; } = [];
    public IReadOnlyList<StreamsTaskAssignment> ActiveTasks { get; init; } = [];
    public IReadOnlyList<StreamsTaskAssignment> StandbyTasks { get; init; } = [];
    public IReadOnlyList<StreamsTaskAssignment> TargetActiveTasks { get; init; } = [];
    public IReadOnlyList<StreamsTaskAssignment> TargetStandbyTasks { get; init; } = [];
}

/// <summary>One described streams group in a neutral Describe result.</summary>
public sealed record StreamsGroupDescription
{
    public required string GroupId { get; init; }
    public StreamsGroupErrorStatus Error { get; init; }
    public StreamsGroupPhase Phase { get; init; }
    public int GroupEpoch { get; init; }
    public int AssignmentEpoch { get; init; }

    /// <summary>
    /// The topology with the partitions of its internal topics decided, null before there is one; as the client sent it
    /// where its topics are missing or do not fit.
    /// </summary>
    public StreamsTopology? Topology { get; init; }

    /// <summary>The name of the assignor the group's tasks are given out with.</summary>
    public string? AssignorName { get; init; }

    /// <summary>The topology's description, null while no member has handed it in.</summary>
    public StreamsTopologyDescription? TopologyDescription { get; init; }
    public IReadOnlyList<StreamsGroupMemberDescription> Members { get; init; } = [];
}
