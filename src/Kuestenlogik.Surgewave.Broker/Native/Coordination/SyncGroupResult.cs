namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What the member is given.</summary>
public record SyncGroupResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>What the member is given.</summary>
    public byte[] Assignment { get; init; } = Array.Empty<byte>();
}
