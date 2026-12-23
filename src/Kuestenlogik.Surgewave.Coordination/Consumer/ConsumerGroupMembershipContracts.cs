namespace Kuestenlogik.Surgewave.Coordination.Consumer;

// Protocol-neutral membership contracts for the classic consumer-group rebalance
// protocol (JoinGroup / SyncGroup / Heartbeat / LeaveGroup), #59. Assignment and
// subscription metadata are opaque byte payloads: the coordinator stores and echoes
// them verbatim, so they are carried by reference (no copy) as byte[].

// ── JoinGroup ───────────────────────────────────────────────────────────────

/// <summary>A join protocol candidate: its name and the opaque subscription metadata bytes.</summary>
public sealed record GroupJoinProtocol(string Name, byte[] Metadata);

/// <summary>Neutral JoinGroup request.</summary>
public sealed record JoinGroupCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>
    /// Whether a member id the group does not know is taken for a new member's. The Kafka protocol refuses it as a
    /// member the group has dropped; the native protocol's clients rejoin under the id they have.
    /// </summary>
    public bool TakesUnknownMemberId { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public required string ClientId { get; init; }

    /// <summary>The fixed id of a static member, or <c>null</c> for a dynamic one.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>The type of the group, <c>consumer</c> for consumers.</summary>
    public required string ProtocolType { get; init; }

    /// <summary>After how long without a heartbeat the member is removed, in milliseconds.</summary>
    public required int SessionTimeoutMs { get; init; }

    /// <summary>How long the group waits for this member to rejoin in a rebalance; 0 takes the session timeout.</summary>
    public int RebalanceTimeoutMs { get; init; }

    /// <summary>The assignment protocols the member supports, its favourite first.</summary>
    public required IReadOnlyList<GroupJoinProtocol> Protocols { get; init; }
}

/// <summary>A member as echoed to the elected leader in a JoinGroup response.</summary>
public sealed record JoinGroupMemberInfo(string MemberId, string? GroupInstanceId, byte[] Metadata);

/// <summary>Neutral JoinGroup result: the generation the member joined, or why it did not.</summary>
public sealed record JoinGroupResult
{
    /// <summary>The outcome.</summary>
    public ConsumerGroupErrorStatus Status { get; init; } = ConsumerGroupErrorStatus.None;

    /// <summary>The generation of the group the member belongs to.</summary>
    public required int GenerationId { get; init; }

    /// <summary>The assignment protocol the group has settled on.</summary>
    public required string ProtocolName { get; init; }

    /// <summary>The member that makes the assignment.</summary>
    public required string LeaderId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The members of the group. Only the leader receives them.</summary>
    public required IReadOnlyList<JoinGroupMemberInfo> Members { get; init; }

    /// <summary>A join that did not happen; generation -1 as Kafka answers it.</summary>
    public static JoinGroupResult Failed(ConsumerGroupErrorStatus status, string memberId) => new()
    {
        Status = status,
        GenerationId = -1,
        ProtocolName = string.Empty,
        LeaderId = string.Empty,
        MemberId = memberId,
        Members = [],
    };
}

// ── SyncGroup ───────────────────────────────────────────────────────────────

/// <summary>A leader-supplied assignment for a member: opaque assignment bytes.</summary>
public sealed record SyncGroupAssignmentInput(string MemberId, byte[] Assignment);

/// <summary>Neutral SyncGroup request.</summary>
public sealed record SyncGroupCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The generation of the group the member belongs to.</summary>
    public required int GenerationId { get; init; }

    /// <summary>The assignment of each member. Only the leader sends it.</summary>
    public required IReadOnlyList<SyncGroupAssignmentInput> Assignments { get; init; }
}

/// <summary>Neutral SyncGroup result: the member's assignment bytes (empty when none).</summary>
public sealed record SyncGroupResult(ConsumerGroupErrorStatus Status, byte[] Assignment);

// ── Heartbeat ───────────────────────────────────────────────────────────────

/// <summary>Neutral classic-protocol Heartbeat request.</summary>
public sealed record GroupHeartbeatCommand(string GroupId, string MemberId, int GenerationId);

/// <summary>Neutral classic-protocol Heartbeat result.</summary>
public sealed record GroupHeartbeatResult(ConsumerGroupErrorStatus Status);

// ── LeaveGroup ──────────────────────────────────────────────────────────────

/// <summary>A member identified in a batch (v3+) LeaveGroup request.</summary>
public sealed record LeaveGroupMemberInput(string MemberId, string? GroupInstanceId);

/// <summary>Neutral LeaveGroup request. A non-empty <see cref="Members"/> list selects the batch path.</summary>
public sealed record LeaveGroupCommand
{
    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The members that leave the group.</summary>
    public required IReadOnlyList<LeaveGroupMemberInput> Members { get; init; }
}

/// <summary>Per-member result of a batch LeaveGroup.</summary>
public sealed record LeaveGroupMemberResult(string MemberId, string? GroupInstanceId, ConsumerGroupErrorStatus Status);

/// <summary>
/// Neutral LeaveGroup result. <see cref="Members"/> is null for the single-member (v0-2)
/// path and non-null (possibly empty) for the batch (v3+) path.
/// </summary>
public sealed record LeaveGroupResult(ConsumerGroupErrorStatus Status, IReadOnlyList<LeaveGroupMemberResult>? Members);
