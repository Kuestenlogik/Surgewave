using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Response when getting schema by ID.
/// </summary>
public sealed class GetSchemaByIdResponse
{
    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string Schema { get; set; } = "";

    /// <summary>The format of the schema.</summary>
    [JsonPropertyName("schemaType")]
    public string SchemaType { get; set; } = "AVRO";

    /// <summary>The schemas this one refers to, or <c>null</c> if there are none.</summary>
    [JsonPropertyName("references")]
    public List<SchemaReferenceResponse>? References { get; set; }
}
