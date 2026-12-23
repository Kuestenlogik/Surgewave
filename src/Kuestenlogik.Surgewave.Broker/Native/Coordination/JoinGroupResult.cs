namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What became of joining a group.</summary>
public record JoinGroupResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Generation of the group, which rises with every rebalance.</summary>
    public int GenerationId { get; init; }

    /// <summary>Way of handing out partitions the group chose.</summary>
    public string ProtocolName { get; init; } = "";

    /// <summary>Member that hands out the partitions.</summary>
    public string LeaderId { get; init; } = "";

    /// <summary>Id of the member.</summary>
    public string MemberId { get; init; } = "";

    /// <summary>Members of the group.</summary>
    public List<JoinGroupMemberInfo> Members { get; init; } = new();
}
