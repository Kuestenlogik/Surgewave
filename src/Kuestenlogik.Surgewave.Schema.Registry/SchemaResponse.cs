using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Schema response.
/// </summary>
public sealed class SchemaResponse
{
    /// <summary>The subject the schema is registered under.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>The id of the schema, unique in the registry.</summary>
    [JsonPropertyName("id")]
    public int Id { get; set; }

    /// <summary>The version of the schema within its subject.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }

    /// <summary>The format of the schema.</summary>
    [JsonPropertyName("schemaType")]
    public string SchemaType { get; set; } = "AVRO";

    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string Schema { get; set; } = "";

    /// <summary>The schemas this one refers to, or <c>null</c> if there are none.</summary>
    [JsonPropertyName("references")]
    public List<SchemaReferenceResponse>? References { get; set; }
}
