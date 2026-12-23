namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// Represents a topic and partition combination
/// </summary>
public readonly record struct TopicPartition
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The number of the partition, starting at 0.</summary>
    public required int Partition { get; init; }

    /// <inheritdoc/>
    public override string ToString() => $"{Topic}-{Partition}";
}
