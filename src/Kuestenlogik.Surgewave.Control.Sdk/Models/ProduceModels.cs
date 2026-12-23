namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Request to produce a message to a topic.
/// </summary>
public sealed class ProduceMessageRequest
{
    /// <summary>Key of the record; null for none.</summary>
    public string? Key { get; set; }

    /// <summary>Value of the record; null for none.</summary>
    public string? Value { get; set; }

    /// <summary>Headers of the record; null for none.</summary>
    public Dictionary<string, string>? Headers { get; set; }

    /// <summary>Partition to write to; null lets the broker choose.</summary>
    public int? Partition { get; set; }
}

/// <summary>
/// Result of producing a message.
/// </summary>
public sealed record ProduceMessageResult(
    string Topic,
    int Partition,
    long Offset,
    DateTimeOffset Timestamp);

/// <summary>
/// A saved message template for quick re-use.
/// </summary>
public sealed class MessageTemplate
{
    /// <summary>Name of the template.</summary>
    public string Name { get; set; } = "";

    /// <summary>Key of the record; null for none.</summary>
    public string? Key { get; set; }

    /// <summary>Value of the record; null for none.</summary>
    public string? Value { get; set; }

    /// <summary>Headers of the record; null for none.</summary>
    public Dictionary<string, string>? Headers { get; set; }

    /// <summary>Form the value is shown in.</summary>
    public string Format { get; set; } = "JSON";
}

/// <summary>
/// Configuration for data masking rules.
/// </summary>
public sealed class DataMaskingConfig
{
    /// <summary>The rules, applied in order.</summary>
    public List<MaskingRule> Rules { get; set; } = [];

    /// <summary>Whether it is on.</summary>
    public bool Enabled { get; set; } = true;
}

/// <summary>
/// A single data masking rule targeting specific fields.
/// </summary>
public sealed class MaskingRule
{
    /// <summary>Name of the rule.</summary>
    public string Name { get; set; } = "";

    /// <summary>What to look for: an expression or a path, by <see cref="Type"/>.</summary>
    public string Pattern { get; set; } = "";

    /// <summary>What to show instead.</summary>
    public string Replacement { get; set; } = "***";

    /// <summary>How the pattern is read.</summary>
    public MaskingRuleType Type { get; set; } = MaskingRuleType.Regex;

    /// <summary>Whether it is on.</summary>
    public bool Enabled { get; set; } = true;
}

/// <summary>
/// Type of masking rule pattern matching.
/// </summary>
public enum MaskingRuleType
{
    /// <summary>A regular expression.</summary>
    Regex,

    /// <summary>A path in a JSON value.</summary>
    JsonPath
}
