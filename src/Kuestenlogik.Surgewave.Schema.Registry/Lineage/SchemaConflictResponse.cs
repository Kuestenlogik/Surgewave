using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Schema.Registry.Lineage;

/// <summary>
/// The 409 body for an incompatible registration, extended with impact data (#13). The first
/// two properties keep the exact wire names of <see cref="ErrorResponse"/> (error_code,
/// message), so Confluent-compatible clients that parse only those keep working — the impact
/// lists are additive fields such clients ignore.
/// </summary>
public sealed record SchemaConflictResponse
{
    /// <summary>The error code of the registry.</summary>
    [JsonPropertyName("error_code")]
    public required int ErrorCode { get; init; }

    /// <summary>What went wrong.</summary>
    [JsonPropertyName("message")]
    public required string Message { get; init; }

    /// <summary>The pipelines that would be affected by the change.</summary>
    [JsonPropertyName("affectedPipelines")]
    public required IReadOnlyList<AffectedPipeline> AffectedPipelines { get; init; }

    /// <summary>The topics those pipelines write to.</summary>
    [JsonPropertyName("downstreamTopics")]
    public required IReadOnlyList<DownstreamTopic> DownstreamTopics { get; init; }
}
