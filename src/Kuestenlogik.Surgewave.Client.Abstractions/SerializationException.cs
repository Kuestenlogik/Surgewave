using Kuestenlogik.Surgewave.Client.Diagnostics;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Direction of serialization operation.
/// </summary>
public enum SerializationDirection
{
    /// <summary>An object was turned into bytes.</summary>
    Serialize,

    /// <summary>Bytes were turned into an object.</summary>
    Deserialize
}

/// <summary>
/// Exception thrown when serialization or deserialization fails.
/// </summary>
public class SerializationException : SurgewaveClientException, IRecoverableException
{
    /// <summary>
    /// The type being serialized/deserialized.
    /// </summary>
    public Type? TargetType { get; }

    /// <summary>
    /// The topic context of the serialization.
    /// </summary>
    public string? Topic { get; }

    /// <summary>
    /// Whether this was a serialize or deserialize operation.
    /// </summary>
    public SerializationDirection Direction { get; }

    /// <summary>
    /// Gets a suggestion for how to recover from this error.
    /// </summary>
    public string? RecoverySuggestion => Diagnostics.RecoverySuggestion.ForSerializationError(TargetType, Direction);

    /// <summary>Creates a new <see cref="SerializationException"/> with its default message.</summary>
    public SerializationException() { }

    /// <summary>Creates a new <see cref="SerializationException"/> with the given message.</summary>
    public SerializationException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="SerializationException"/> with the given message and its cause.
    /// </summary>
    public SerializationException(string message, Exception innerException) : base(message, innerException) { }

    /// <summary>
    /// Creates the exception for a value that could not be converted, with a message made from the arguments.
    /// </summary>
    public SerializationException(SerializationDirection direction, Type? targetType, string? topic, Exception? innerException = null)
        : base(FormatMessage(direction, targetType, topic), innerException!)
    {
        Direction = direction;
        TargetType = targetType;
        Topic = topic;
    }

    /// <summary>Creates the exception for a value that could not be converted, with the given message.</summary>
    public SerializationException(string message, SerializationDirection direction, Type? targetType, string? topic)
        : base(message)
    {
        Direction = direction;
        TargetType = targetType;
        Topic = topic;
    }

    private static string FormatMessage(SerializationDirection direction, Type? targetType, string? topic)
    {
        var typeName = targetType?.Name ?? "unknown type";
        var topicInfo = topic != null ? $" for topic '{topic}'" : "";
        return direction == SerializationDirection.Serialize
            ? $"Failed to serialize {typeName}{topicInfo}"
            : $"Failed to deserialize to {typeName}{topicInfo}";
    }
}
