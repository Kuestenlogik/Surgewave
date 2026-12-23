namespace Kuestenlogik.Surgewave.Streams.ExceptionHandling;

/// <summary>
/// Exception thrown when production fails and the handler returns Fail.
/// </summary>
public sealed class ProductionException : Exception
{
    /// <summary>Topic the record was meant for.</summary>
    public string Topic { get; } = string.Empty;

    /// <summary>Creates a new <see cref="ProductionException"/> with its default message.</summary>
    public ProductionException()
    {
    }

    /// <summary>Creates a new <see cref="ProductionException"/> with the given message.</summary>
    public ProductionException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Creates a new <see cref="ProductionException"/> with the given message and its cause.
    /// </summary>
    public ProductionException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Creates the exception for a record that could not be written.</summary>
    public ProductionException(string topic, string message, Exception innerException)
        : base(message, innerException)
    {
        Topic = topic;
    }
}
