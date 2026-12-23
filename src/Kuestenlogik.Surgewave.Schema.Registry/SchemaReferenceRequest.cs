using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Schema reference in a request.
/// </summary>
public sealed class SchemaReferenceRequest
{
    /// <summary>The name the schema uses for the reference.</summary>
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    /// <summary>The subject the referenced schema is registered under.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>The version of the referenced schema.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }
}
