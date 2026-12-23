namespace Kuestenlogik.Surgewave.Control.Models.Chat;

/// <summary>A message in a conversation.</summary>
public record ChatMessageModel
{
    /// <summary>Id it is known by.</summary>
    public required string Id { get; init; }

    /// <summary>Who said it, such as <c>user</c> or <c>assistant</c>.</summary>
    public required string Role { get; init; }

    /// <summary>What was said.</summary>
    public required string Content { get; set; }

    /// <summary>When it was said.</summary>
    public DateTimeOffset Timestamp { get; init; }

    /// <summary>More about the message.</summary>
    public Dictionary<string, string>? Metadata { get; init; }
}

/// <summary>A message to a pipeline that chats.</summary>
public record ChatRequest
{
    /// <summary>What the user says.</summary>
    public required string Message { get; init; }

    /// <summary>Conversation it belongs to; null starts a new one.</summary>
    public string? SessionId { get; init; }
}

/// <summary>The answer of a pipeline that chats.</summary>
public record ChatResponse
{
    /// <summary>Id of the conversation.</summary>
    public required string SessionId { get; init; }

    /// <summary>Id of the message.</summary>
    public required string MessageId { get; init; }

    /// <summary>The answer.</summary>
    public required string Content { get; init; }

    /// <summary>Who answered, such as <c>assistant</c>.</summary>
    public required string Role { get; init; }

    /// <summary>When it answered.</summary>
    public DateTimeOffset Timestamp { get; init; }

    /// <summary>More about the message.</summary>
    public Dictionary<string, string>? Metadata { get; init; }
}

/// <summary>Says that a message was taken; the answer comes later.</summary>
public record AsyncChatResponse
{
    /// <summary>Id of the conversation.</summary>
    public required string SessionId { get; init; }

    /// <summary>Id of the message.</summary>
    public required string MessageId { get; init; }
}

/// <summary>The messages of a conversation.</summary>
public record ChatHistoryResponse
{
    /// <summary>Id of the conversation.</summary>
    public required string SessionId { get; init; }

    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The messages, oldest first.</summary>
    public IReadOnlyList<ChatMessageModel> Messages { get; init; } = [];

    /// <summary>When the conversation began.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>When something was said last.</summary>
    public DateTimeOffset LastActivityAt { get; init; }
}

/// <summary>The conversations of a pipeline.</summary>
public record ChatSessionListResponse
{
    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The conversations.</summary>
    public IReadOnlyList<ChatSessionSummary> Sessions { get; init; } = [];
}

/// <summary>A conversation without its messages.</summary>
public record ChatSessionSummary
{
    /// <summary>Id of the conversation.</summary>
    public required string SessionId { get; init; }

    /// <summary>How many messages it has.</summary>
    public int MessageCount { get; init; }

    /// <summary>How many messages wait for an answer.</summary>
    public int PendingCount { get; init; }

    /// <summary>When the conversation began.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>When something was said last.</summary>
    public DateTimeOffset LastActivityAt { get; init; }
}

/// <summary>The topics a pipeline chats over.</summary>
public record ChatTopicInfo
{
    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Topic the user's messages go to.</summary>
    public required string SignalTopic { get; init; }

    /// <summary>Topic the answers come from.</summary>
    public required string ResponseTopic { get; init; }
}
