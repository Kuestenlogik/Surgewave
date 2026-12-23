namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>A member, as the group's leader sees it.</summary>
public record JoinGroupMemberInfo
{
    /// <summary>Id of the member.</summary>
    public string MemberId { get; init; } = "";

    /// <summary>Id a static member keeps over restarts; null for a dynamic member.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>What the member tells the assignor.</summary>
    public byte[] Metadata { get; init; } = Array.Empty<byte>();
}
