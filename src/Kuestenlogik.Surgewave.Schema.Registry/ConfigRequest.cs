using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Configuration request.
/// </summary>
public sealed class ConfigRequest
{
    /// <summary>The compatibility level to set, such as <c>BACKWARD</c>.</summary>
    [JsonPropertyName("compatibility")]
    public string? Compatibility { get; set; }
}
