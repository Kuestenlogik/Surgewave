namespace Kuestenlogik.Surgewave.Streams.ExceptionHandling;

/// <summary>
/// Exception thrown when deserialization fails and the handler returns Fail.
/// </summary>
public sealed class DeserializationException : Exception
{
    /// <summary>Topic the record came from.</summary>
    public string Topic { get; } = string.Empty;

    /// <summary>Partition the record came from.</summary>
    public int Partition { get; }

    /// <summary>Offset of the record.</summary>
    public long Offset { get; }

    /// <summary>Creates a new <see cref="DeserializationException"/> with its default message.</summary>
    public DeserializationException()
    {
    }

    /// <summary>Creates a new <see cref="DeserializationException"/> with the given message.</summary>
    public DeserializationException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Creates a new <see cref="DeserializationException"/> with the given message and its cause.
    /// </summary>
    public DeserializationException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Creates the exception for a record that could not be read.</summary>
    public DeserializationException(string topic, int partition, long offset, string message, Exception innerException)
        : base(message, innerException)
    {
        Topic = topic;
        Partition = partition;
        Offset = offset;
    }
}
