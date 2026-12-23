namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>A group without its members.</summary>
public record GroupInfo
{
    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; } = "";

    /// <summary>Kind of group, such as <c>consumer</c>.</summary>
    public string ProtocolType { get; init; } = "";

    /// <summary>State the group is in.</summary>
    public string State { get; init; } = "";
}
