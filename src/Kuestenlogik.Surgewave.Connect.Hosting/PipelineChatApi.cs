using System.Text.Json;
using Kuestenlogik.Surgewave.Connect;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

using Kuestenlogik.Surgewave.Plugins;

namespace Kuestenlogik.Surgewave.Connect.Pipelines.Chat;

/// <summary>
/// Holder for the pipeline chat manager instance.
/// </summary>
public static class PipelineChatManagerHolder
{
    /// <summary>The manager of the running host, or <c>null</c> if chat is not set up.</summary>
    public static PipelineChatManager? Instance { get; set; }
}

/// <summary>
/// REST API for pipeline chat functionality.
/// Provides endpoints for sending messages to agent-based pipelines
/// and managing chat sessions.
/// </summary>
public static class PipelineChatApi
{
    /// <summary>
    /// Maps chat API endpoints under /api/pipelines/{id}/chat.
    /// </summary>
    public static IEndpointRouteBuilder MapSurgewavePipelineChat(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/pipelines/{pipelineId}/chat")
            .WithTags("Pipeline Chat")
            .WithMetadata(new ChangesTakeRole(SurgewaveRoles.Pipelines, SurgewaveRoles.Clients));

        // Send a message and wait for response
        group.MapPost("", SendMessage)
            .WithName("SendChatMessage")
            .WithSummary("Send a chat message to an agent pipeline and wait for a response")
            .Produces<ChatResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        // Send a message and stream the response via Server-Sent Events
        group.MapPost("/stream", StreamMessage)
            .WithName("StreamChatMessage")
            .WithSummary("Send a chat message and stream the response as Server-Sent Events")
            .Produces(StatusCodes.Status200OK, contentType: "text/event-stream")
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        // Send a message without waiting (fire-and-forget)
        group.MapPost("/async", SendMessageAsync)
            .WithName("SendChatMessageAsync")
            .WithSummary("Send a chat message without waiting for a response")
            .Produces<AsyncChatResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound);

        // Get chat history for a session
        group.MapGet("/sessions/{sessionId}/history", GetHistory)
            .WithName("GetChatHistory")
            .WithSummary("Get conversation history for a chat session")
            .Produces<ChatHistoryResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound);

        // List sessions for a pipeline
        group.MapGet("/sessions", ListSessions)
            .WithName("ListChatSessions")
            .WithSummary("List active chat sessions for a pipeline")
            .Produces<ChatSessionListResponse>();

        // Delete a session
        group.MapDelete("/sessions/{sessionId}", DeleteSession)
            .WithName("DeleteChatSession")
            .WithSummary("Delete a chat session")
            .Produces(StatusCodes.Status204NoContent)
            .ProducesProblem(StatusCodes.Status404NotFound);

        // Get topic info (for pipeline editor wiring)
        group.MapGet("/topics", GetChatTopics)
            .WithName("GetChatTopics")
            .WithSummary("Get the signal and response topic names for wiring in pipelines")
            .Produces<ChatTopicInfo>();

        return app;
    }

    private static async Task<IResult> SendMessage(string pipelineId, ChatRequest request, CancellationToken cancellationToken)
    {
        var manager = GetManager();
        if (manager is null)
            return Results.Problem("Chat service not available", statusCode: StatusCodes.Status503ServiceUnavailable);

        var orchestrator = PipelineOrchestratorHolder.Instance;
        if (orchestrator?.Get(pipelineId) is null)
            return Results.NotFound(new ProblemDetails { Detail = $"Pipeline '{pipelineId}' not found" });

        var sessionId = request.SessionId ?? Guid.NewGuid().ToString("N");

        try
        {
            var response = await manager.SendMessageAsync(pipelineId, sessionId, request.Message, cancellationToken);
            return Results.Ok(new ChatResponse
            {
                SessionId = sessionId,
                MessageId = response.Id,
                Content = response.Content,
                Role = response.Role,
                Timestamp = response.Timestamp,
                Metadata = response.Metadata
            });
        }
        catch (Exception ex)
        {
            return Results.Problem(ex.Message, statusCode: StatusCodes.Status500InternalServerError);
        }
    }

    private static async Task<IResult> SendMessageAsync(string pipelineId, ChatRequest request, CancellationToken cancellationToken)
    {
        var manager = GetManager();
        if (manager is null)
            return Results.Problem("Chat service not available", statusCode: StatusCodes.Status503ServiceUnavailable);

        var orchestrator = PipelineOrchestratorHolder.Instance;
        if (orchestrator?.Get(pipelineId) is null)
            return Results.NotFound(new ProblemDetails { Detail = $"Pipeline '{pipelineId}' not found" });

        var sessionId = request.SessionId ?? Guid.NewGuid().ToString("N");

        var messageId = await manager.SendMessageFireAndForgetAsync(pipelineId, sessionId, request.Message, cancellationToken);
        return Results.Ok(new AsyncChatResponse
        {
            SessionId = sessionId,
            MessageId = messageId
        });
    }

    private static readonly JsonSerializerOptions s_sseJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
    };

    private static async Task StreamMessage(HttpContext httpContext, string pipelineId, ChatRequest request, CancellationToken cancellationToken)
    {
        var manager = GetManager();
        if (manager is null)
        {
            httpContext.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await httpContext.Response.WriteAsJsonAsync(
                new ProblemDetails { Detail = "Chat service not available" }, cancellationToken);
            return;
        }

        var orchestrator = PipelineOrchestratorHolder.Instance;
        if (orchestrator?.Get(pipelineId) is null)
        {
            httpContext.Response.StatusCode = StatusCodes.Status404NotFound;
            await httpContext.Response.WriteAsJsonAsync(
                new ProblemDetails { Detail = $"Pipeline '{pipelineId}' not found" }, cancellationToken);
            return;
        }

        var sessionId = request.SessionId ?? Guid.NewGuid().ToString("N");

        httpContext.Response.ContentType = "text/event-stream";
        httpContext.Response.Headers.CacheControl = "no-cache";
        httpContext.Response.Headers.Connection = "keep-alive";

        try
        {
            await foreach (var evt in manager.StreamChatAsync(pipelineId, sessionId, request.Message, cancellationToken))
            {
                var json = JsonSerializer.Serialize(evt, s_sseJsonOptions);
                await httpContext.Response.WriteAsync($"event: {evt.Type}\ndata: {json}\n\n", cancellationToken);
                await httpContext.Response.Body.FlushAsync(cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Client disconnected, normal for SSE
        }
        catch (Exception ex)
        {
            var errorEvt = new ChatStreamEvent { Type = "error", Error = ex.Message };
            var json = JsonSerializer.Serialize(errorEvt, s_sseJsonOptions);
            try
            {
                await httpContext.Response.WriteAsync($"event: error\ndata: {json}\n\n", cancellationToken);
                await httpContext.Response.Body.FlushAsync(cancellationToken);
            }
            catch
            {
                // Response may already be completed
            }
        }
    }

    private static IResult GetHistory(string pipelineId, string sessionId)
    {
        var manager = GetManager();
        if (manager is null)
            return Results.Problem("Chat service not available", statusCode: StatusCodes.Status503ServiceUnavailable);

        var session = manager.GetSession(pipelineId, sessionId);
        if (session is null)
            return Results.NotFound(new ProblemDetails { Detail = $"Session '{sessionId}' not found" });

        return Results.Ok(new ChatHistoryResponse
        {
            SessionId = session.SessionId,
            PipelineId = session.PipelineId,
            Messages = session.History,
            CreatedAt = session.CreatedAt,
            LastActivityAt = session.LastActivityAt
        });
    }

    private static IResult ListSessions(string pipelineId)
    {
        var manager = GetManager();
        if (manager is null)
            return Results.Problem("Chat service not available", statusCode: StatusCodes.Status503ServiceUnavailable);

        var sessions = manager.ListSessions(pipelineId);
        return Results.Ok(new ChatSessionListResponse
        {
            PipelineId = pipelineId,
            Sessions = sessions.Select(s => new ChatSessionSummary
            {
                SessionId = s.SessionId,
                MessageCount = s.MessageCount,
                PendingCount = s.PendingCount,
                CreatedAt = s.CreatedAt,
                LastActivityAt = s.LastActivityAt
            }).ToList()
        });
    }

    private static IResult DeleteSession(string pipelineId, string sessionId)
    {
        var manager = GetManager();
        if (manager is null)
            return Results.Problem("Chat service not available", statusCode: StatusCodes.Status503ServiceUnavailable);

        return manager.RemoveSession(pipelineId, sessionId)
            ? Results.NoContent()
            : Results.NotFound(new ProblemDetails { Detail = $"Session '{sessionId}' not found" });
    }

    private static IResult GetChatTopics(string pipelineId)
    {
        return Results.Ok(new ChatTopicInfo
        {
            PipelineId = pipelineId,
            SignalTopic = PipelineChatManager.GetSignalTopicName(pipelineId),
            ResponseTopic = PipelineChatManager.GetResponseTopicName(pipelineId)
        });
    }

    private static PipelineChatManager? GetManager() => PipelineChatManagerHolder.Instance;
}

// --- Request/Response Models ---

/// <summary>A message to the chat of a pipeline.</summary>
public record ChatRequest
{
    /// <summary>The text of the message.</summary>
    public required string Message { get; init; }

    /// <summary>The session to go on with, or <c>null</c> to begin a new one.</summary>
    public string? SessionId { get; init; }
}

/// <summary>The answer of a pipeline to a chat message.</summary>
public record ChatResponse
{
    /// <summary>The session the answer belongs to.</summary>
    public required string SessionId { get; init; }

    /// <summary>The id of the answer.</summary>
    public required string MessageId { get; init; }

    /// <summary>The text of the answer.</summary>
    public required string Content { get; init; }

    /// <summary>Who speaks, as chat models name it: <c>assistant</c> for the pipeline.</summary>
    public required string Role { get; init; }

    /// <summary>When the answer was given.</summary>
    public DateTimeOffset Timestamp { get; init; }

    /// <summary>Further values the pipeline has added.</summary>
    public Dictionary<string, string>? Metadata { get; init; }
}

/// <summary>Confirms a message whose answer is not waited for.</summary>
public record AsyncChatResponse
{
    /// <summary>The session the message belongs to.</summary>
    public required string SessionId { get; init; }

    /// <summary>The id of the message.</summary>
    public required string MessageId { get; init; }
}

/// <summary>The messages of one session.</summary>
public record ChatHistoryResponse
{
    /// <summary>The id of the session.</summary>
    public required string SessionId { get; init; }

    /// <summary>The pipeline the session talks to.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The messages, oldest first.</summary>
    public required IReadOnlyList<ChatMessage> Messages { get; init; }

    /// <summary>When the session began.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>When the last message was exchanged.</summary>
    public DateTimeOffset LastActivityAt { get; init; }
}

/// <summary>The sessions of one pipeline.</summary>
public record ChatSessionListResponse
{
    /// <summary>The id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The sessions.</summary>
    public required IReadOnlyList<ChatSessionSummary> Sessions { get; init; }
}

/// <summary>One session in a list.</summary>
public record ChatSessionSummary
{
    /// <summary>The id of the session.</summary>
    public required string SessionId { get; init; }

    /// <summary>The messages exchanged so far.</summary>
    public int MessageCount { get; init; }

    /// <summary>The messages that still wait for an answer.</summary>
    public int PendingCount { get; init; }

    /// <summary>When the session began.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>When the last message was exchanged.</summary>
    public DateTimeOffset LastActivityAt { get; init; }
}

/// <summary>The topics the chat of a pipeline runs over.</summary>
public record ChatTopicInfo
{
    /// <summary>The id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The topic the user's messages are written to.</summary>
    public required string SignalTopic { get; init; }

    /// <summary>The topic the answers are read from.</summary>
    public required string ResponseTopic { get; init; }
}

