namespace Kuestenlogik.Surgewave.Coordination.ShareGroups;

// Protocol-neutral membership contracts for share groups (KIP-932): ShareGroupHeartbeat + ShareGroupDescribe (#59).

// ── ShareGroupHeartbeat ─────────────────────────────────────────────────────

/// <summary>Neutral ShareGroupHeartbeat request. MemberEpoch -1 signals a leave.</summary>
public sealed record ShareGroupHeartbeatCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The epoch of the member. It grows with every new assignment.</summary>
    public required int MemberEpoch { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public required string ClientId { get; init; }

    /// <summary>The rack the member stands in, or <c>null</c>.</summary>
    public string? RackId { get; init; }

    /// <summary>The topics the member subscribes to, or <c>null</c> if nothing has changed.</summary>
    public IReadOnlyList<string>? SubscribedTopicNames { get; init; }
}

/// <summary>A topic + its partitions in a heartbeat assignment (by topic id).</summary>
public sealed record ShareTopicPartitions(Guid TopicId, IReadOnlyList<int> Partitions);

/// <summary>The member's heartbeat assignment; null means "no assignment".</summary>
public sealed record ShareAssignment(IReadOnlyList<ShareTopicPartitions> TopicPartitions);

/// <summary>Neutral ShareGroupHeartbeat result. The classic path has no error branch (join/leave both succeed).</summary>
public sealed record ShareGroupHeartbeatResult
{
    /// <summary>Why the heartbeat was not served; <see cref="ShareGroupErrorStatus.None"/> when it was (#219).</summary>
    public ShareGroupErrorStatus Status { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The epoch of the member. It grows with every new assignment.</summary>
    public required int MemberEpoch { get; init; }

    /// <summary>How often the member has to send a heartbeat, in milliseconds.</summary>
    public required int HeartbeatIntervalMs { get; init; }

    /// <summary>The partitions of the member, or <c>null</c> if nothing has changed.</summary>
    public ShareAssignment? Assignment { get; init; }
}

// ── ShareGroupDescribe ──────────────────────────────────────────────────────

/// <summary>A topic + partitions in a describe assignment (carries the topic name too).</summary>
public sealed record ShareDescribeTopicPartitions
{
    /// <summary>The id of the topic.</summary>
    public required Guid TopicId { get; init; }

    /// <summary>The name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required IReadOnlyList<int> Partitions { get; init; }
}

/// <summary>The partitions of a member.</summary>
public sealed record ShareDescribeAssignment(IReadOnlyList<ShareDescribeTopicPartitions> TopicPartitions);

/// <summary>A member of a share group.</summary>
public sealed record ShareGroupMemberDescription
{
    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The rack the member stands in, or <c>null</c>.</summary>
    public string? RackId { get; init; }

    /// <summary>The epoch of the member. It grows with every new assignment.</summary>
    public required int MemberEpoch { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public required string ClientId { get; init; }

    /// <summary>The address the client connects from.</summary>
    public required string ClientHost { get; init; }

    /// <summary>The topics the member subscribes to.</summary>
    public required IReadOnlyList<string> SubscribedTopicNames { get; init; }

    /// <summary>The partitions of the member.</summary>
    public required ShareDescribeAssignment Assignment { get; init; }
}

/// <summary>
/// A described share group. When <see cref="Status"/> is <see cref="ShareGroupErrorStatus.InvalidGroupId"/>
/// the group was not found and only <see cref="GroupId"/> is meaningful.
/// </summary>
public sealed record ShareGroupDescription
{
    /// <summary>The outcome.</summary>
    public required ShareGroupErrorStatus Status { get; init; }

    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The state of the group, in Kafka's words.</summary>
    public required string GroupState { get; init; }

    /// <summary>The epoch of the group. It grows whenever its members or subscriptions change.</summary>
    public int GroupEpoch { get; init; }

    /// <summary>The epoch the current assignment was made for.</summary>
    public int AssignmentEpoch { get; init; }

    /// <summary>The assignor of the group.</summary>
    public required string AssignorName { get; init; }

    /// <summary>The members of the group.</summary>
    public required IReadOnlyList<ShareGroupMemberDescription> Members { get; init; }
}
