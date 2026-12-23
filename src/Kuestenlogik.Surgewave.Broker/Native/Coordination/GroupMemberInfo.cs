namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>A member of a group.</summary>
public record GroupMemberInfo
{
    /// <summary>Id of the member.</summary>
    public string MemberId { get; init; } = "";

    /// <summary>Id a static member keeps over restarts; null for a dynamic member.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>Client id the member gave.</summary>
    public string ClientId { get; init; } = "";

    /// <summary>What the member tells the assignor.</summary>
    public byte[] Metadata { get; init; } = Array.Empty<byte>();

    /// <summary>What the member is given.</summary>
    public byte[] Assignment { get; init; } = Array.Empty<byte>();
}
