using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Response after registering a schema.
/// </summary>
public sealed class RegisterSchemaResponse
{
    /// <summary>The id of the registered schema.</summary>
    [JsonPropertyName("id")]
    public int Id { get; set; }
}
