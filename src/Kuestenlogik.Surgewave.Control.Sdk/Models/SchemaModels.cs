using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Schema information response.
/// </summary>
public sealed class SchemaModel
{
    /// <summary>Subject the schema is in.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>Id it is known by.</summary>
    [JsonPropertyName("id")]
    public int Id { get; set; }

    /// <summary>Version of the schema.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    [JsonPropertyName("schemaType")]
    public string SchemaType { get; set; } = "AVRO";

    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string Schema { get; set; } = "";

    /// <summary>Other schemas it refers to.</summary>
    [JsonPropertyName("references")]
    public List<SchemaReferenceModel>? References { get; set; }
}

/// <summary>
/// Schema reference for nested schemas.
/// </summary>
public sealed class SchemaReferenceModel
{
    /// <summary>Name the schema refers to it by.</summary>
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    /// <summary>Subject the other schema is in.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>Version of the other schema.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }
}

/// <summary>
/// Request to register a new schema.
/// </summary>
public sealed class RegisterSchemaRequest
{
    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string? Schema { get; set; }

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    [JsonPropertyName("schemaType")]
    public string? SchemaType { get; set; }

    /// <summary>Other schemas it refers to.</summary>
    [JsonPropertyName("references")]
    public List<SchemaReferenceModel>? References { get; set; }
}

/// <summary>
/// Response after registering a schema.
/// </summary>
public sealed class RegisterSchemaResponse
{
    /// <summary>Id it is known by.</summary>
    [JsonPropertyName("id")]
    public int Id { get; set; }
}

/// <summary>
/// Compatibility configuration response.
/// </summary>
public sealed class CompatibilityConfigModel
{
    /// <summary>What a new version must stay compatible with, such as <c>BACKWARD</c>.</summary>
    [JsonPropertyName("compatibilityLevel")]
    public string CompatibilityLevel { get; set; } = "BACKWARD";
}

/// <summary>
/// Compatibility check response.
/// </summary>
public sealed class CompatibilityCheckResult
{
    /// <summary>Whether the schema can be registered.</summary>
    [JsonPropertyName("is_compatible")]
    public bool IsCompatible { get; set; }

    /// <summary>Why it cannot.</summary>
    [JsonPropertyName("messages")]
    public List<string>? Messages { get; set; }
}

/// <summary>
/// Subject with version count for listing.
/// </summary>
public sealed class SubjectInfoModel
{
    /// <summary>Subject the schema is in.</summary>
    public string Subject { get; set; } = "";

    /// <summary>How many versions it has.</summary>
    public int VersionCount { get; set; }

    /// <summary>Kind of its newest schema.</summary>
    public string? LatestSchemaType { get; set; }

    /// <summary>What a new version must stay compatible with; null follows the registry's setting.</summary>
    public string? CompatibilityLevel { get; set; }
}

/// <summary>
/// Inferred schema response from the inference API.
/// </summary>
public sealed class InferredSchemaModel
{
    /// <summary>Name of the topic.</summary>
    [JsonPropertyName("topic")]
    public string Topic { get; set; } = "";

    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string Schema { get; set; } = "";

    /// <summary>Records that were looked at.</summary>
    [JsonPropertyName("sampleCount")]
    public int SampleCount { get; set; }

    /// <summary>Records that could be read.</summary>
    [JsonPropertyName("validMessageCount")]
    public int ValidMessageCount { get; set; }

    /// <summary>What was seen of each field.</summary>
    [JsonPropertyName("fieldStats")]
    public List<FieldStatisticModel> FieldStats { get; set; } = [];

    /// <summary>When it was worked out.</summary>
    [JsonPropertyName("inferredAt")]
    public DateTimeOffset InferredAt { get; set; }
}

/// <summary>
/// Field-level statistics from schema inference.
/// </summary>
public sealed class FieldStatisticModel
{
    /// <summary>Where the field is.</summary>
    [JsonPropertyName("path")]
    public string Path { get; set; } = "";

    /// <summary>Kind of value it has.</summary>
    [JsonPropertyName("type")]
    public string Type { get; set; } = "";

    /// <summary>Form of the value, such as a date.</summary>
    [JsonPropertyName("format")]
    public string? Format { get; set; }

    /// <summary>Whether it can be null.</summary>
    [JsonPropertyName("nullable")]
    public bool Nullable { get; set; }

    /// <summary>In how many records it was.</summary>
    [JsonPropertyName("seenCount")]
    public int SeenCount { get; set; }

    /// <summary>How many records were looked at.</summary>
    [JsonPropertyName("totalCount")]
    public int TotalCount { get; set; }

    /// <summary>Whether every record had it.</summary>
    [JsonPropertyName("required")]
    public bool Required { get; set; }
}

/// <summary>
/// Response from GET /schemas/ids/{id} — schema by global ID.
/// </summary>
public sealed class SchemaByIdModel
{
    /// <summary>The schema itself.</summary>
    [JsonPropertyName("schema")]
    public string Schema { get; set; } = "";

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    [JsonPropertyName("schemaType")]
    public string SchemaType { get; set; } = "AVRO";
}

/// <summary>
/// Subject-version pair returned from GET /schemas/ids/{id}/versions.
/// </summary>
public sealed class SubjectVersionModel
{
    /// <summary>Subject the schema is in.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>Version of the schema.</summary>
    [JsonPropertyName("version")]
    public int Version { get; set; }
}

/// <summary>
/// Summary of an auto-inferred schema.
/// </summary>
public sealed class InferredSchemaSummaryModel
{
    /// <summary>Name of the topic.</summary>
    [JsonPropertyName("topic")]
    public string Topic { get; set; } = "";

    /// <summary>Subject the schema is in.</summary>
    [JsonPropertyName("subject")]
    public string Subject { get; set; } = "";

    /// <summary>How many fields were found.</summary>
    [JsonPropertyName("fieldCount")]
    public int FieldCount { get; set; }

    /// <summary>Records that were looked at.</summary>
    [JsonPropertyName("sampleCount")]
    public int SampleCount { get; set; }

    /// <summary>When it was worked out last.</summary>
    [JsonPropertyName("lastInferredAt")]
    public DateTimeOffset LastInferredAt { get; set; }

    /// <summary>Whether it is in the registry.</summary>
    [JsonPropertyName("registered")]
    public bool Registered { get; set; }

    /// <summary>Id it has in the registry; null when it is not there.</summary>
    [JsonPropertyName("schemaId")]
    public int? SchemaId { get; set; }
}
