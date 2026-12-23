namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>The offset a group goes on from.</summary>
public record FetchOffsetResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Offset the group goes on from; -1 when it has none.</summary>
    public long Offset { get; init; }
}
