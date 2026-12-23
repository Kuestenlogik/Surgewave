using Kuestenlogik.Surgewave.Client.Diagnostics;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Exception thrown when a topic or partition does not exist.
/// </summary>
public class TopicPartitionException : SurgewaveClientException, IRecoverableException
{
    /// <summary>The topic, or <c>null</c> if it is not known.</summary>
    public string? Topic { get; }

    /// <summary>The partition, or <c>null</c> if the topic as a whole is meant.</summary>
    public int? Partition { get; }

    /// <summary>
    /// Gets a suggestion for how to recover from this error.
    /// </summary>
    public string? RecoverySuggestion => Diagnostics.RecoverySuggestion.ForTopicPartitionError(Topic, Partition);

    /// <summary>Creates a new <see cref="TopicPartitionException"/> with its default message.</summary>
    public TopicPartitionException() { }

    /// <summary>Creates a new <see cref="TopicPartitionException"/> with the given message.</summary>
    public TopicPartitionException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="TopicPartitionException"/> with the given message and its cause.
    /// </summary>
    public TopicPartitionException(string message, Exception innerException) : base(message, innerException) { }

    /// <summary>Creates the exception for a topic or one of its partitions, with a message made from them.</summary>
    public TopicPartitionException(string topic, int? partition = null)
        : base(partition.HasValue
            ? $"Topic '{topic}' partition {partition} does not exist"
            : $"Topic '{topic}' does not exist")
    {
        Topic = topic;
        Partition = partition;
    }
}
