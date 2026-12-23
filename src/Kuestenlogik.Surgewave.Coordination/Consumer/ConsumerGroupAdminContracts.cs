namespace Kuestenlogik.Surgewave.Coordination.Consumer;

// Protocol-neutral admin contracts (DescribeGroups / ListGroups / DeleteGroups), #59.

// ── DescribeGroups ──────────────────────────────────────────────────────────

/// <summary>A member as reported by DescribeGroups (opaque metadata/assignment bytes echoed verbatim).</summary>
public sealed record GroupDescriptionMember
{
    /// <summary>The id of the member.</summary>
    public required string MemberId { get; init; }

    /// <summary>The fixed id of a static member, or <c>null</c> for a dynamic one.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>The name the client has given itself.</summary>
    public required string ClientId { get; init; }

    /// <summary>The address the client connects from.</summary>
    public required string ClientHost { get; init; }

    /// <summary>What the member told the group about itself when it joined.</summary>
    public required byte[] MemberMetadata { get; init; }

    /// <summary>The partitions of the member, as its protocol encodes them.</summary>
    public required byte[] MemberAssignment { get; init; }
}

/// <summary>
/// A described group. When <see cref="Status"/> is <see cref="ConsumerGroupErrorStatus.InvalidGroupId"/>
/// the group was not found and only <see cref="GroupId"/> is meaningful.
/// </summary>
public sealed record GroupDescription
{
    /// <summary>The outcome.</summary>
    public required ConsumerGroupErrorStatus Status { get; init; }

    /// <summary>The id of the group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The state of the group, in Kafka's words.</summary>
    public required string GroupState { get; init; }

    /// <summary>The type of the group, <c>consumer</c> for consumers.</summary>
    public required string ProtocolType { get; init; }

    /// <summary>The assignment protocol the group has settled on.</summary>
    public required string ProtocolData { get; init; }

    /// <summary>The members of the group.</summary>
    public required IReadOnlyList<GroupDescriptionMember> Members { get; init; }

    /// <summary>The operations the caller may perform on the group, as a bit field.</summary>
    public int AuthorizedOperations { get; init; }
}

// ── ListGroups ──────────────────────────────────────────────────────────────

/// <summary>A group as reported by ListGroups; <paramref name="GroupType"/> is classic or consumer (KIP-848).</summary>
public sealed record GroupListing(string GroupId, string ProtocolType, string GroupState, string GroupType);

// ── DeleteGroups ────────────────────────────────────────────────────────────

/// <summary>Per-group result of a DeleteGroups request (idempotent: not-found reports success).</summary>
public sealed record DeleteGroupResult(string GroupId, ConsumerGroupErrorStatus Status);
