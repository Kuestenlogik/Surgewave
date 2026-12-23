using Kuestenlogik.Surgewave.Control.Models.Chat;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Chats with a pipeline.</summary>
public interface IChatApiClient
{
    /// <summary>Sends a message and waits for the answer.</summary>
    Task<ChatResponse> SendMessageAsync(string pipelineId, string message, string? sessionId = null, CancellationToken ct = default);

    /// <summary>Sends a message without waiting for the answer.</summary>
    Task<AsyncChatResponse> SendMessageFireAndForgetAsync(string pipelineId, string message, string? sessionId = null, CancellationToken ct = default);

    /// <summary>Sends a message and returns the answer as it is written.</summary>
    IAsyncEnumerable<ChatStreamEvent> StreamMessageAsync(string pipelineId, string message, string? sessionId = null, CancellationToken ct = default);

    /// <summary>The messages of a conversation.</summary>
    Task<ChatHistoryResponse> GetHistoryAsync(string pipelineId, string sessionId, CancellationToken ct = default);

    /// <summary>The conversations of a pipeline.</summary>
    Task<ChatSessionListResponse> ListSessionsAsync(string pipelineId, CancellationToken ct = default);

    /// <summary>Deletes a conversation.</summary>
    Task DeleteSessionAsync(string pipelineId, string sessionId, CancellationToken ct = default);

    /// <summary>The topics the pipeline chats over.</summary>
    Task<ChatTopicInfo> GetTopicsAsync(string pipelineId, CancellationToken ct = default);
}
