namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What became of leaving a group.</summary>
public record LeaveGroupResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }
}
