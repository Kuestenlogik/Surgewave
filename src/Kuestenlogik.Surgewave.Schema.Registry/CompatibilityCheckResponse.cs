using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Compatibility check response.
/// </summary>
public sealed class CompatibilityCheckResponse
{
    /// <summary>Whether the schema is compatible.</summary>
    [JsonPropertyName("is_compatible")]
    public bool IsCompatible { get; set; }

    /// <summary>What makes the schema incompatible, if that was asked for.</summary>
    [JsonPropertyName("messages")]
    public IReadOnlyList<string>? Messages { get; set; }
}
