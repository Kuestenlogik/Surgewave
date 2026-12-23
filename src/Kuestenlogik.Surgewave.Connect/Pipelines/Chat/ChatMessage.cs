namespace Kuestenlogik.Surgewave.Connect.Pipelines.Chat;

/// <summary>
/// A single message in a pipeline chat session.
/// </summary>
public sealed record ChatMessage
{
    /// <summary>The id of the message.</summary>
    public required string Id { get; init; }

    /// <summary>Who speaks: <c>user</c>, <c>assistant</c> or <c>system</c>.</summary>
    public required string Role { get; init; } // "user", "assistant", "system"

    /// <summary>The text of the message.</summary>
    public required string Content { get; init; }

    /// <summary>When the message was written.</summary>
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Further values that belong to the message.</summary>
    public Dictionary<string, string>? Metadata { get; init; }
}
