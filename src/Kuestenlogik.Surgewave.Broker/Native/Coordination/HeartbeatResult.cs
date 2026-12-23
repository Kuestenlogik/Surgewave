namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What became of a heartbeat.</summary>
public record HeartbeatResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }
}
