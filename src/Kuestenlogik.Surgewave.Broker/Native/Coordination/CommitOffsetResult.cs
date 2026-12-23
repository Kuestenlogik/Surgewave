namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What became of committing an offset.</summary>
public record CommitOffsetResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }
}
