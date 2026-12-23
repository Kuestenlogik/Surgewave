namespace Kuestenlogik.Surgewave.Streams.Dlq;

/// <summary>
/// Represents a record that failed processing and was sent to a dead letter queue.
/// </summary>
public sealed record DeadLetterRecord
{
    /// <summary>Topic the record came from.</summary>
    public required string OriginalTopic { get; init; }

    /// <summary>Partition the record came from.</summary>
    public required int OriginalPartition { get; init; }

    /// <summary>Offset the record had there.</summary>
    public required long OriginalOffset { get; init; }

    /// <summary>Key of the record.</summary>
    public required byte[] Key { get; init; }

    /// <summary>Value of the record.</summary>
    public required byte[] Value { get; init; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    public required long Timestamp { get; init; }

    /// <summary>Application that gave the record up.</summary>
    public required string ApplicationId { get; init; }

    /// <summary>Type of the exception.</summary>
    public required string ExceptionType { get; init; }

    /// <summary>What the exception says.</summary>
    public required string ExceptionMessage { get; init; }

    /// <summary>Stack trace of the exception; null when it is left out.</summary>
    public string? StackTrace { get; init; }

    /// <summary>How often it was tried again.</summary>
    public int RetryCount { get; init; }

    /// <summary>When it was given up.</summary>
    public DateTimeOffset FailedAt { get; init; } = DateTimeOffset.UtcNow;
}
