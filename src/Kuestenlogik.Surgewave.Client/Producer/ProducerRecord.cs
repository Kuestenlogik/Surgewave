namespace Kuestenlogik.Surgewave.Client.Producer;

/// <summary>
/// Producer record to be sent
/// </summary>
public sealed record ProducerRecord
{
    /// <summary>The topic to write to.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition to write to, or <c>null</c> to have it chosen.</summary>
    public int? Partition { get; init; }

    /// <summary>The key, or <c>null</c> for none.</summary>
    public byte[]? Key { get; init; }

    /// <summary>The value.</summary>
    public required byte[] Value { get; init; }

    /// <summary>The headers, or <c>null</c> for none.</summary>
    public Dictionary<string, byte[]>? Headers { get; init; }

    /// <summary>The timestamp in milliseconds since the epoch, or <c>null</c> for now.</summary>
    public long? Timestamp { get; init; }
}
