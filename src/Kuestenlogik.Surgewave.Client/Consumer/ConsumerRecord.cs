namespace Kuestenlogik.Surgewave.Client.Consumer;

/// <summary>
/// Consumer record
/// </summary>
public sealed record ConsumerRecord
{
    /// <summary>The topic the record was read from.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition the record was read from.</summary>
    public required int Partition { get; init; }

    /// <summary>The offset of the record in its partition.</summary>
    public required long Offset { get; init; }

    /// <summary>The timestamp of the record, in milliseconds since the epoch.</summary>
    public required long Timestamp { get; init; }

    /// <summary>The key, or <c>null</c> if the record has none.</summary>
    public byte[]? Key { get; init; }

    /// <summary>The value.</summary>
    public required byte[] Value { get; init; }

    /// <summary>The headers, or <c>null</c> if the record has none.</summary>
    public Dictionary<string, byte[]>? Headers { get; init; }
}
