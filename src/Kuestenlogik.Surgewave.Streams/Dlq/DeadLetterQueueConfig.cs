using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Streams.Dlq;

/// <summary>
/// Configuration for dead letter queue behavior.
/// </summary>
public sealed class DeadLetterQueueConfig : IValidatableConfig
{
    /// <summary>Whether records that fail are written to a dead letter topic.</summary>
    public bool Enabled { get; init; }

    /// <summary>What is added to a topic's name for its dead letter topic.</summary>
    [Required]
    [MinLength(1)]
    public string TopicSuffix { get; init; } = ".DLQ";

    /// <summary>How often a record is tried again before it is given up.</summary>
    [Range(0, 1_000)]
    public int MaxRetries { get; init; }

    /// <summary>Whether the stack trace is written along.</summary>
    public bool IncludeStackTrace { get; init; } = true;

    /// <summary>Whether the record's headers are written along.</summary>
    public bool IncludeHeaders { get; init; } = true;

    /// <summary>The dead letter topic of a topic.</summary>
    public string GetDlqTopicName(string sourceTopic) => $"{sourceTopic}{TopicSuffix}";

    /// <summary>No dead letter topic.</summary>
    public static DeadLetterQueueConfig Disabled => new() { Enabled = false };

    /// <inheritdoc />
    public IReadOnlyList<string> Validate() => ConfigValidator.ValidateDataAnnotations(this);
}
