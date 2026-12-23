namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// Represents a message in the log with metadata
/// </summary>
public readonly record struct Message
{
    /// <summary>The offset of the message in its partition.</summary>
    public required long Offset { get; init; }

    /// <summary>The timestamp of the message, in milliseconds since the epoch.</summary>
    public required long Timestamp { get; init; }

    /// <summary>The key, empty if there is none.</summary>
    public required ReadOnlyMemory<byte> Key { get; init; }

    /// <summary>The value.</summary>
    public required ReadOnlyMemory<byte> Value { get; init; }

    /// <summary>The headers, serialized.</summary>
    public required ReadOnlyMemory<byte> Headers { get; init; }

    /// <summary>The bytes the message takes, with the length fields before key, value and headers.</summary>
    public int TotalSize =>
        sizeof(long) + // Offset
        sizeof(long) + // Timestamp
        sizeof(int) + Key.Length + // Key length + data
        sizeof(int) + Value.Length + // Value length + data
        sizeof(int) + Headers.Length; // Headers length + data
}
