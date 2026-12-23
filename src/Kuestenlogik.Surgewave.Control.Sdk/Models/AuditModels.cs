using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Single audit event.
/// </summary>
public sealed class AuditEventModel
{
    /// <summary>Id of the event.</summary>
    [JsonPropertyName("eventId")]
    public string EventId { get; set; } = "";

    /// <summary>What happened.</summary>
    [JsonPropertyName("eventType")]
    public string EventType { get; set; } = "";

    /// <summary>When it happened, in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    public long Timestamp { get; set; }

    /// <summary>Who did it.</summary>
    [JsonPropertyName("principal")]
    public string? Principal { get; set; }

    /// <summary>Address the request came from.</summary>
    [JsonPropertyName("clientAddress")]
    public string? ClientAddress { get; set; }

    /// <summary>Client id the request gave.</summary>
    [JsonPropertyName("clientId")]
    public string? ClientId { get; set; }

    /// <summary>Broker that recorded it.</summary>
    [JsonPropertyName("brokerId")]
    public int BrokerId { get; set; }

    /// <summary>Kind of resource it was done to.</summary>
    [JsonPropertyName("resourceType")]
    public string? ResourceType { get; set; }

    /// <summary>Name of the resource it was done to.</summary>
    [JsonPropertyName("resourceName")]
    public string? ResourceName { get; set; }

    /// <summary>Whether it was allowed and worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Why it failed; null when it did not.</summary>
    [JsonPropertyName("errorMessage")]
    public string? ErrorMessage { get; set; }

    /// <summary>More about the event.</summary>
    [JsonPropertyName("details")]
    public Dictionary<string, string>? Details { get; set; }

    /// <summary>Id shared by events of the same request.</summary>
    [JsonPropertyName("correlationId")]
    public string? CorrelationId { get; set; }

    /// <summary>When it happened.</summary>
    public DateTime TimestampUtc => DateTimeOffset.FromUnixTimeMilliseconds(Timestamp).UtcDateTime;
}

/// <summary>
/// Query result for audit events.
/// </summary>
public sealed class AuditQueryResult
{
    /// <summary>The events, newest first.</summary>
    [JsonPropertyName("events")]
    public List<AuditEventModel> Events { get; set; } = [];

    /// <summary>How many events match.</summary>
    [JsonPropertyName("totalCount")]
    public int TotalCount { get; set; }

    /// <summary>Whether there are more than were returned.</summary>
    [JsonPropertyName("hasMore")]
    public bool HasMore { get; set; }

    /// <summary>What the broker has to say, such as that auditing is off.</summary>
    [JsonPropertyName("message")]
    public string? Message { get; set; }
}

/// <summary>
/// Audit statistics.
/// </summary>
public sealed class AuditStatsModel
{
    /// <summary>Whether events are recorded.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>Broker that answered.</summary>
    [JsonPropertyName("brokerId")]
    public int BrokerId { get; set; }

    /// <summary>How many recent events the broker keeps ready.</summary>
    [JsonPropertyName("recentEventCount")]
    public int RecentEventCount { get; set; }
}

/// <summary>
/// Audit configuration.
/// </summary>
public sealed class AuditConfigModel
{
    /// <summary>Whether events are recorded.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>Partitions of the audit topic.</summary>
    [JsonPropertyName("partitions")]
    public int Partitions { get; set; }

    /// <summary>Copies of each partition of the audit topic.</summary>
    [JsonPropertyName("replicationFactor")]
    public short ReplicationFactor { get; set; }

    /// <summary>How long events are kept, in milliseconds.</summary>
    [JsonPropertyName("retentionMs")]
    public long RetentionMs { get; set; }

    /// <summary>Whether work on internal topics is left out.</summary>
    [JsonPropertyName("excludeInternalTopics")]
    public bool ExcludeInternalTopics { get; set; }

    /// <summary>Whether successful sign-ins are recorded.</summary>
    [JsonPropertyName("logSuccessfulAuthentication")]
    public bool LogSuccessfulAuthentication { get; set; }

    /// <summary>Whether every check of a permission is recorded.</summary>
    [JsonPropertyName("logAuthorizationChecks")]
    public bool LogAuthorizationChecks { get; set; }

    /// <summary>Kinds of events to record; empty for all.</summary>
    [JsonPropertyName("includeEventTypes")]
    public List<string> IncludeEventTypes { get; set; } = [];

    /// <summary>Kinds of events to leave out.</summary>
    [JsonPropertyName("excludeEventTypes")]
    public List<string> ExcludeEventTypes { get; set; } = [];
}
