using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Subject-version pair.
/// </summary>
public sealed class SubjectVersion
{
    /// <summary>The subject the schema is registered under.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>The version of the schema within its subject.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }
}
