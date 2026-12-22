using Kuestenlogik.Surgewave.Coordination.Streams;

namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>A task: a subtopology, and the partition of its source topics it processes.</summary>
internal readonly record struct StreamsTask(string Subtopology, int Partition);

/// <summary>State of a streams group (KIP-1071).</summary>
internal sealed class StreamsGroupState
{
    public required string GroupId { get; init; }

    /// <summary>Counts the changes the assignment follows: members, topology and topics.</summary>
    public int GroupEpoch { get; set; }

    /// <summary>The epoch the target assignment was made for.</summary>
    public int AssignmentEpoch { get; set; }

    /// <summary>The topology the first member brought, null before that.</summary>
    public StreamsTopology? Topology { get; set; }

    /// <summary>The topology's topics as they were when the target assignment was made.</summary>
    public long TopicsFingerprint { get; set; }

    /// <summary>The epoch of the topology whose topics were all there, -1 while they are not.</summary>
    public int ValidatedTopologyEpoch { get; set; } = -1;

    public Dictionary<string, StreamsGroupMember> Members { get; } = new(StringComparer.Ordinal);

    // Not kept in the log, as in Kafka: a coordinator that takes the group over starts anew with these.

    /// <summary>Counts the changes of who can be asked for which partitions.</summary>
    public int EndpointInformationEpoch { get; set; }

    /// <summary>The member that asked for the whole application to stop.</summary>
    public string? ShutdownRequestedBy { get; set; }

    /// <summary>The topology's description and the epoch it is of (KIP-1331); its members are asked for it again.</summary>
    public (int TopologyEpoch, StreamsTopologyDescription Description)? Description { get; set; }

    public StreamsGroupMember? StaticMember(string instanceId)
        => Members.Values.FirstOrDefault(m => string.Equals(m.InstanceId, instanceId, StringComparison.Ordinal));
}

/// <summary>Where a member is on its way to the target assignment; the values are Kafka's.</summary>
internal enum StreamsMemberState
{
    Stable = 0,

    /// <summary>The member has tasks to give up first.</summary>
    UnrevokedTasks = 1,

    /// <summary>The member waits for tasks others have not given up yet.</summary>
    UnreleasedTasks = 2,
}

/// <summary>A member of a streams group.</summary>
internal sealed class StreamsGroupMember
{
    public required string MemberId { get; init; }
    public string? InstanceId { get; set; }
    public string? RackId { get; set; }
    public string ClientId { get; set; } = string.Empty;
    public string ClientHost { get; set; } = string.Empty;

    /// <summary>The Streams instance the member is a thread of; its threads share the state on disk.</summary>
    public string ProcessId { get; set; } = string.Empty;
    public int RebalanceTimeoutMs { get; set; } = -1;
    public int TopologyEpoch { get; set; }
    public StreamsEndpoint? UserEndpoint { get; set; }
    public Dictionary<string, string> ClientTags { get; set; } = new(StringComparer.Ordinal);

    public int MemberEpoch { get; set; }
    public int PreviousMemberEpoch { get; set; }
    public StreamsMemberState State { get; set; }

    /// <summary>The active tasks the member has, with the group epoch it got each in.</summary>
    public Dictionary<StreamsTask, int> Active { get; set; } = [];
    public HashSet<StreamsTask> Standby { get; set; } = [];

    /// <summary>The active tasks the member was told to give up and has not said it did.</summary>
    public Dictionary<StreamsTask, int> ActivePendingRevocation { get; set; } = [];
    public HashSet<StreamsTask> StandbyPendingRevocation { get; set; } = [];

    public HashSet<StreamsTask> TargetActive { get; set; } = [];
    public HashSet<StreamsTask> TargetStandby { get; set; } = [];

    // Not kept in the log.
    public DateTimeOffset LastHeartbeat { get; set; }

    /// <summary>When the member has to have given up what it was told to, null when there is nothing.</summary>
    public DateTimeOffset? RevocationDeadline { get; set; }
    public IReadOnlyList<StreamsTaskOffset> TaskOffsets { get; set; } = [];
    public IReadOnlyList<StreamsTaskOffset> TaskEndOffsets { get; set; } = [];

    /// <summary>Whether the member left and will be back under its instance id.</summary>
    public bool IsAway => MemberEpoch == StreamsGroupCoordinator.LeaveStaticEpoch;
}
