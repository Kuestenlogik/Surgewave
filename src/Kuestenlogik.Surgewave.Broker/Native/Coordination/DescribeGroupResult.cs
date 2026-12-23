namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>A group with its members.</summary>
public record DescribeGroupResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; } = "";

    /// <summary>State the group is in.</summary>
    public string State { get; init; } = "";

    /// <summary>Kind of group, such as <c>consumer</c>.</summary>
    public string ProtocolType { get; init; } = "";

    /// <summary>Way of handing out partitions the group chose.</summary>
    public string ProtocolName { get; init; } = "";

    /// <summary>Generation of the group, which rises with every rebalance.</summary>
    public int GenerationId { get; init; }

    /// <summary>Members of the group.</summary>
    public List<GroupMemberInfo> Members { get; init; } = new();
}
