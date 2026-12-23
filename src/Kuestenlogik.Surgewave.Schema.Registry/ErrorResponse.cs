using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Error response.
/// </summary>
public sealed class ErrorResponse
{
    /// <summary>The error code of the registry, such as 40401.</summary>
    [JsonPropertyName("error_code")]
    public int ErrorCode { get; set; }

    /// <summary>What went wrong.</summary>
    [JsonPropertyName("message")]
    public string Message { get; set; } = "";
}
