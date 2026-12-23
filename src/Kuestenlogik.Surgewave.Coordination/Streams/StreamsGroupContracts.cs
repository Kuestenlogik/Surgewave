namespace Kuestenlogik.Surgewave.Coordination.Streams;

/// <summary>What became of a streams group request (KIP-1071), protocol-neutral.</summary>
public enum StreamsGroupErrorStatus
{
    /// <summary>No error.</summary>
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
    /// <summary>The group has no members.</summary>
    Empty,

    /// <summary>The topics of the topology are not all there yet, or do not fit together.</summary>
    NotReady,

    /// <summary>Members are on their way to the group's current assignment.</summary>
    Reconciling,

    /// <summary>Every member has its target assignment.</summary>
    Stable,
}

/// <summary>What a member is told about its group with a heartbeat; the values are Kafka's.</summary>
public enum StreamsGroupStatusCode
{
    /// <summary>The member runs an older topology than the group.</summary>
    StaleTopology = 0,

    /// <summary>A source topic does not exist.</summary>
    MissingSourceTopics = 1,

    /// <summary>Topics that are read together have different numbers of partitions.</summary>
    IncorrectlyPartitionedTopics = 2,

    /// <summary>A repartition or changelog topic does not exist.</summary>
    MissingInternalTopics = 3,

    /// <summary>A member has asked all instances to shut down.</summary>
    ShutdownApplication = 4,

    /// <summary>The assignment waits for more members.</summary>
    AssignmentDelayed = 5,

    /// <summary>A tag that the assignment of standby tasks relies on is missing at some member.</summary>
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
/// <param name="Name">The name of the topic.</param>
/// <param name="Partitions">0 where the group decides.</param>
/// <param name="ReplicationFactor">0 for the broker's default.</param>
/// <param name="Configs">The configuration of the topic, by key.</param>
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

    /// <summary>The changelog topics of the state stores.</summary>
    public IReadOnlyList<StreamsTopicInfo> StateChangelogTopics { get; init; } = [];

    /// <summary>The repartition topics the subtopology writes to.</summary>
    public IReadOnlyList<string> RepartitionSinkTopics { get; init; } = [];

    /// <summary>The repartition topics the subtopology reads from.</summary>
    public IReadOnlyList<StreamsTopicInfo> RepartitionSourceTopics { get; init; } = [];

    /// <summary>The topics that have to have the same number of partitions.</summary>
    public IReadOnlyList<StreamsCopartitionGroup> CopartitionGroups { get; init; } = [];
}

/// <summary>A streams application's topology: its epoch plus its subtopologies.</summary>
public sealed record StreamsTopology(int Epoch, IReadOnlyList<StreamsSubtopology> Subtopologies);

/// <summary>Neutral StreamsGroupHeartbeat request. What is null has not changed since the member's last heartbeat.</summary>
public sealed record StreamsHeartbeatCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>0 to join, -1 to leave, -2 for a static member that will be back.</summary>
    public int MemberEpoch { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public string? ClientId { get; init; }

    /// <summary>The address the client connects from.</summary>
    public string? ClientHost { get; init; }

    /// <summary>The fixed id of a static member, or <c>null</c> for a dynamic one.</summary>
    public string? InstanceId { get; init; }

    /// <summary>The rack the member stands in, or <c>null</c>.</summary>
    public string? RackId { get; init; }

    /// <summary>How long the member may take to give tasks up; -1 where unchanged.</summary>
    public int RebalanceTimeoutMs { get; init; } = -1;

    /// <summary>Only with a join.</summary>
    public StreamsTopology? Topology { get; init; }

    /// <summary>The tasks the member processes.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? ActiveTasks { get; init; }

    /// <summary>The tasks the member keeps a copy of the state for.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? StandbyTasks { get; init; }

    /// <summary>The tasks the member restores before it takes them over.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? WarmupTasks { get; init; }

    /// <summary>The id of the process the member runs in.</summary>
    public string? ProcessId { get; init; }

    /// <summary>The address other instances reach the member's state stores at, or <c>null</c>.</summary>
    public StreamsEndpoint? UserEndpoint { get; init; }

    /// <summary>The tags the member has set for itself.</summary>
    public IReadOnlyList<KeyValuePair<string, string>>? ClientTags { get; init; }

    /// <summary>How far the member has restored the state of its tasks.</summary>
    public IReadOnlyList<StreamsTaskOffset>? TaskOffsets { get; init; }

    /// <summary>The end of the changelogs of the member's tasks.</summary>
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
    /// <summary>The outcome.</summary>
    public StreamsGroupErrorStatus Error { get; init; }

    /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
    public string? ErrorMessage { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The epoch of the member. It grows with every new assignment.</summary>
    public int MemberEpoch { get; init; }

    /// <summary>How often the member has to send a heartbeat, in milliseconds.</summary>
    public int HeartbeatIntervalMs { get; init; }

    /// <summary>How far behind a warm-up task may be to be taken over.</summary>
    public long AcceptableRecoveryLag { get; init; }

    /// <summary>How often the member reports the offsets of its tasks, in milliseconds.</summary>
    public int TaskOffsetIntervalMs { get; init; }

    /// <summary>What stands in the way of processing, if anything.</summary>
    public IReadOnlyList<StreamsGroupStatusInfo> Statuses { get; init; } = [];

    /// <summary>The member's active tasks, null when they did not change.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? ActiveTasks { get; init; }

    /// <summary>The member's standby tasks, null when they did not change.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? StandbyTasks { get; init; }

    /// <summary>The member's warm-up tasks, null when they did not change; this broker gives none.</summary>
    public IReadOnlyList<StreamsTaskAssignment>? WarmupTasks { get; init; }

    /// <summary>The version of the endpoints the member knows. It grows whenever they change.</summary>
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
    /// <summary>No node.</summary>
    None = 0,

    /// <summary>A node that reads from topics.</summary>
    Source = 1,

    /// <summary>A node that processes records.</summary>
    Processor = 2,

    /// <summary>A node that writes to a topic.</summary>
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
    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The epoch of the member. It grows with every new assignment.</summary>
    public int MemberEpoch { get; init; }

    /// <summary>The fixed id of a static member, or <c>null</c> for a dynamic one.</summary>
    public string? InstanceId { get; init; }

    /// <summary>The rack the member stands in, or <c>null</c>.</summary>
    public string? RackId { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public string? ClientId { get; init; }

    /// <summary>The address the client connects from.</summary>
    public string? ClientHost { get; init; }

    /// <summary>The epoch of the topology the member runs.</summary>
    public int TopologyEpoch { get; init; }

    /// <summary>The id of the process the member runs in.</summary>
    public string? ProcessId { get; init; }

    /// <summary>The address other instances reach the member's state stores at, or <c>null</c>.</summary>
    public StreamsEndpoint? UserEndpoint { get; init; }

    /// <summary>The tags the member has set for itself.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> ClientTags { get; init; } = [];

    /// <summary>How far the member has restored the state of its tasks.</summary>
    public IReadOnlyList<StreamsTaskOffset> TaskOffsets { get; init; } = [];

    /// <summary>The end of the changelogs of the member's tasks.</summary>
    public IReadOnlyList<StreamsTaskOffset> TaskEndOffsets { get; init; } = [];

    /// <summary>The tasks the member processes.</summary>
    public IReadOnlyList<StreamsTaskAssignment> ActiveTasks { get; init; } = [];

    /// <summary>The tasks the member keeps a copy of the state for.</summary>
    public IReadOnlyList<StreamsTaskAssignment> StandbyTasks { get; init; } = [];

    /// <summary>The tasks the member is to process.</summary>
    public IReadOnlyList<StreamsTaskAssignment> TargetActiveTasks { get; init; } = [];

    /// <summary>The tasks the member is to keep a copy of the state for.</summary>
    public IReadOnlyList<StreamsTaskAssignment> TargetStandbyTasks { get; init; } = [];
}

/// <summary>One described streams group in a neutral Describe result.</summary>
public sealed record StreamsGroupDescription
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The outcome.</summary>
    public StreamsGroupErrorStatus Error { get; init; }

    /// <summary>What the group is doing.</summary>
    public StreamsGroupPhase Phase { get; init; }

    /// <summary>The epoch of the group. It grows whenever its members or subscriptions change.</summary>
    public int GroupEpoch { get; init; }

    /// <summary>The epoch the current assignment was made for.</summary>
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

    /// <summary>The members of the group.</summary>
    public IReadOnlyList<StreamsGroupMemberDescription> Members { get; init; } = [];
}
