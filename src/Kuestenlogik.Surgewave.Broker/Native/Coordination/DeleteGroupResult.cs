namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What became of deleting a group.</summary>
public record DeleteGroupResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }
}
