namespace Kuestenlogik.Surgewave.Core.Configuration;

/// <summary>What <see cref="KafkaProperties.Translate"/> made of a set of Kafka properties.</summary>
public sealed class KafkaPropertiesTranslation
{
    /// <summary>The settings with their values, named below the <c>Surgewave</c> section.</summary>
    public required IReadOnlyDictionary<string, string> Settings { get; init; }

    /// <summary>The properties that have no counterpart.</summary>
    public required IReadOnlyList<string> Unknown { get; init; }

    /// <summary>What a counterpart cannot express, one sentence each.</summary>
    public required IReadOnlyList<string> Errors { get; init; }
}
