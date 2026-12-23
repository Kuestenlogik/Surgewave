namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// Batch of messages for efficient I/O
/// </summary>
public sealed record MessageBatch
{
    /// <summary>The offset of the first message.</summary>
    public required long BaseOffset { get; init; }

    /// <summary>The partition the batch belongs to.</summary>
    public required int PartitionId { get; init; }

    /// <summary>The messages, in the order of their offsets.</summary>
    public required List<Message> Messages { get; init; }

    /// <summary>The timestamp of the batch, in milliseconds since the epoch.</summary>
    public required long Timestamp { get; init; }

    /// <summary>The number of messages.</summary>
    public int MessageCount => Messages.Count;

    /// <summary>The offset of the last message.</summary>
    public long LastOffset => BaseOffset + MessageCount - 1;
}
