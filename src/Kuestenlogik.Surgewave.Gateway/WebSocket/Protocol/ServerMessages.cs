using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Gateway.WebSocket.Protocol;

/// <summary>
/// Subscribe response payload.
/// </summary>
public sealed class SubscribeResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Id of the subscription.</summary>
    [JsonPropertyName("subscription_id")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? SubscriptionId { get; set; }

    /// <summary>Topic the subscription reads.</summary>
    [JsonPropertyName("topic")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Topic { get; set; }

    /// <summary>Partitions the subscription reads.</summary>
    [JsonPropertyName("partitions")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int[]? Partitions { get; set; }

    /// <summary>Why it failed; null when it worked.</summary>
    [JsonPropertyName("error")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Error { get; set; }
}

/// <summary>
/// Unsubscribe response payload.
/// </summary>
public sealed class UnsubscribeResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Id of the subscription.</summary>
    [JsonPropertyName("subscription_id")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? SubscriptionId { get; set; }
}

/// <summary>
/// Single message delivery payload.
/// </summary>
public sealed class MessagePayload
{
    /// <summary>Id of the subscription.</summary>
    [JsonPropertyName("subscription_id")]
    public required string SubscriptionId { get; set; }

    /// <summary>Topic the record is in.</summary>
    [JsonPropertyName("topic")]
    public required string Topic { get; set; }

    /// <summary>Partition the record is in.</summary>
    [JsonPropertyName("partition")]
    public int Partition { get; set; }

    /// <summary>Offset of the record.</summary>
    [JsonPropertyName("offset")]
    public long Offset { get; set; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    public long Timestamp { get; set; }

    /// <summary>Key of the record; null for none.</summary>
    [JsonPropertyName("key")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Key { get; set; }

    /// <summary>Value of the record.</summary>
    [JsonPropertyName("value")]
    public required string Value { get; set; }

    /// <summary>Headers of the record; null for none.</summary>
    [JsonPropertyName("headers")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, string>? Headers { get; set; }
}

/// <summary>
/// Single record in a message batch.
/// </summary>
public sealed class MessageBatchRecord
{
    /// <summary>Offset of the record.</summary>
    [JsonPropertyName("offset")]
    public long Offset { get; set; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    public long Timestamp { get; set; }

    /// <summary>Key of the record; null for none.</summary>
    [JsonPropertyName("key")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Key { get; set; }

    /// <summary>Value of the record.</summary>
    [JsonPropertyName("value")]
    public required string Value { get; set; }

    /// <summary>Headers of the record; null for none.</summary>
    [JsonPropertyName("headers")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, string>? Headers { get; set; }
}

/// <summary>
/// Batch message delivery payload.
/// </summary>
public sealed class MessageBatchPayload
{
    /// <summary>Id of the subscription.</summary>
    [JsonPropertyName("subscription_id")]
    public required string SubscriptionId { get; set; }

    /// <summary>Topic the record is in.</summary>
    [JsonPropertyName("topic")]
    public required string Topic { get; set; }

    /// <summary>Partition the record is in.</summary>
    [JsonPropertyName("partition")]
    public int Partition { get; set; }

    /// <summary>Offset after the last record consumers may read.</summary>
    [JsonPropertyName("high_watermark")]
    public long HighWatermark { get; set; }

    /// <summary>Records of the batch, by offset.</summary>
    [JsonPropertyName("records")]
    public required MessageBatchRecord[] Records { get; set; }
}

/// <summary>
/// Produce response payload.
/// </summary>
public sealed class ProduceResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Topic the record was written to.</summary>
    [JsonPropertyName("topic")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Topic { get; set; }

    /// <summary>Partition the record was written to.</summary>
    [JsonPropertyName("partition")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public int Partition { get; set; }

    /// <summary>Offset the record was given.</summary>
    [JsonPropertyName("offset")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public long Offset { get; set; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public long Timestamp { get; set; }

    /// <summary>Why it failed; null when it worked.</summary>
    [JsonPropertyName("error")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Error { get; set; }
}

/// <summary>
/// Single result in a produce batch response.
/// </summary>
public sealed class ProduceBatchResult
{
    /// <summary>Partition the record was written to.</summary>
    [JsonPropertyName("partition")]
    public int Partition { get; set; }

    /// <summary>Offset the record was given.</summary>
    [JsonPropertyName("offset")]
    public long Offset { get; set; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    public long Timestamp { get; set; }

    /// <summary>Why it failed; null when it worked.</summary>
    [JsonPropertyName("error")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Error { get; set; }
}

/// <summary>
/// Produce batch response payload.
/// </summary>
public sealed class ProduceBatchResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Topic the record is in.</summary>
    [JsonPropertyName("topic")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Topic { get; set; }

    /// <summary>What became of each record, in the order they were sent.</summary>
    [JsonPropertyName("results")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public ProduceBatchResult[]? Results { get; set; }
}

/// <summary>
/// Commit response payload.
/// </summary>
public sealed class CommitResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Why it failed; null when it worked.</summary>
    [JsonPropertyName("error")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Error { get; set; }
}

/// <summary>
/// Admin response payload.
/// </summary>
public sealed class AdminResponsePayload
{
    /// <summary>Whether it worked.</summary>
    [JsonPropertyName("success")]
    public bool Success { get; set; }

    /// <summary>Request this answers, one of <see cref="AdminActionType"/>.</summary>
    [JsonPropertyName("action")]
    public required string Action { get; set; }

    /// <summary>What the request or event has to say; its form depends on its kind.</summary>
    [JsonPropertyName("data")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public object? Data { get; set; }

    /// <summary>Why it failed; null when it worked.</summary>
    [JsonPropertyName("error")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Error { get; set; }
}

/// <summary>
/// Admin event payload.
/// </summary>
public sealed class AdminEventPayload
{
    /// <summary>What happened, one of <see cref="AdminEventType"/>.</summary>
    [JsonPropertyName("event_type")]
    public required string EventType { get; set; }

    /// <summary>Cluster it happened in.</summary>
    [JsonPropertyName("cluster_id")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ClusterId { get; set; }

    /// <summary>What the request or event has to say; its form depends on its kind.</summary>
    [JsonPropertyName("data")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public object? Data { get; set; }
}

/// <summary>
/// Error response payload.
/// </summary>
public sealed class ErrorPayload
{
    /// <summary>Kind of error, one of <see cref="WebSocketErrorCode"/>.</summary>
    [JsonPropertyName("code")]
    public required string Code { get; set; }

    /// <summary>The error in words.</summary>
    [JsonPropertyName("message")]
    public required string Message { get; set; }

    /// <summary>More about the error.</summary>
    [JsonPropertyName("details")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public object? Details { get; set; }
}

/// <summary>
/// Pong response payload.
/// </summary>
public sealed class PongPayload
{
    /// <summary>Time the gateway answered, in Unix milliseconds.</summary>
    [JsonPropertyName("timestamp")]
    public long Timestamp { get; set; }
}
