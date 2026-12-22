using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Microsoft.AspNetCore.Http;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>Answers the call of a tool with the call of the gRPC API behind it.</summary>
internal sealed class McpToolHandler(InnerGrpcCalls calls, IHttpContextAccessor accessor)
{
    internal async ValueTask<CallToolResult> CallAsync(CallToolRequestParams? request, CancellationToken cancellationToken)
    {
        var tool = McpToolCatalog.Find(request?.Name ?? "")
            ?? throw new McpProtocolException($"There is no tool \"{request?.Name}\".", McpErrorCode.InvalidParams);
        var caller = accessor.HttpContext
            ?? throw new InvalidOperationException("A tool is called with an HTTP request.");

        McpArguments arguments;
        try
        {
            arguments = McpArguments.Read(tool, request!.Arguments ?? Enumerable.Empty<KeyValuePair<string, JsonElement>>());
        }
        catch (ArgumentException ex)
        {
            return Failed(StatusCode.InvalidArgument, ex.Message);
        }

        var answer = await InvokeAsync(caller, tool, arguments, cancellationToken).ConfigureAwait(false);
        if (answer.Status.StatusCode != StatusCode.OK)
            return Failed(answer.Status.StatusCode, answer.Status.Detail);

        JsonObject content;
        if (tool.Call.IsServerStreaming)
        {
            content = new JsonObject
            {
                [McpArguments.Messages] = new JsonArray([.. answer.Messages.Select(message => (JsonNode)ToJson(message))]),
                // Whether the broker ended the stream, or the tool stopped listening.
                ["ended"] = !answer.Stopped,
            };
        }
        else if (answer.Messages is [var message])
        {
            content = ToJson(message);
            if (tool.IsPaged)
                McpPaging.Cut(content, tool.Call.OutputType, arguments.Offset, arguments.PageSize);
        }
        else
        {
            return Failed(StatusCode.Internal, "The call ended without an answer.");
        }

        return new CallToolResult
        {
            Content = [new TextContentBlock { Text = content.ToJsonString() }],
            StructuredContent = JsonSerializer.SerializeToElement(content),
            IsError = answer.Messages.Any(IsRefusal),
        };
    }

    private async Task<Answer> InvokeAsync(
        HttpContext caller, McpTool tool, McpArguments arguments, CancellationToken cancellationToken)
    {
        var streams = tool.Call.IsServerStreaming;
        using var listening = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (streams)
            listening.CancelAfter(arguments.Wait);

        var messages = new List<IMessage>();
        var call = calls.Start(caller, tool.Call, cancellationToken);
        // Beside the reading: a call may answer before it has all of them.
        var sending = SendAsync(call, arguments.Requests, listening.Token);
        try
        {
            while (await call.ReadAsync(listening.Token).ConfigureAwait(false) is { } message)
            {
                messages.Add(message);
                if (streams && messages.Count == arguments.PageSize)
                    return new Answer(Status.DefaultSuccess, messages, Stopped: true);
            }
            return new Answer(call.Status, messages, Stopped: false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return new Answer(Status.DefaultSuccess, messages, Stopped: true);
        }
        finally
        {
            await call.DisposeAsync().ConfigureAwait(false);
            await sending.ConfigureAwait(false);
        }
    }

    private static async Task SendAsync(InnerGrpcCall call, IReadOnlyList<IMessage> messages, CancellationToken cancellationToken)
    {
        try
        {
            foreach (var message in messages)
            {
                if (!await call.SendAsync(message, cancellationToken).ConfigureAwait(false))
                    return;
            }
            await call.CompleteAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Said by the reading.
        }
    }

    private static JsonObject ToJson(IMessage message) => JsonNode.Parse(GrpcApi.Json.Format(message))!.AsObject();

    // Most calls say in their answer what went wrong, and end well as calls.
    private static bool IsRefusal(IMessage message) =>
        message.Descriptor.FindFieldByName("status") is { IsRepeated: false } field
        && field.Accessor.GetValue(message) is ResponseStatus { ErrorCode: not ErrorCode.None };

    private static CallToolResult Failed(StatusCode code, string reason) => new()
    {
        Content = [new TextContentBlock { Text = $"{code}: {reason}" }],
        IsError = true,
    };

    /// <param name="Status">How the call ended; OK where the tool stopped listening.</param>
    /// <param name="Messages">The messages of the answer.</param>
    /// <param name="Stopped">Whether the tool stopped listening before the broker had ended the call.</param>
    private sealed record Answer(Status Status, IReadOnlyList<IMessage> Messages, bool Stopped);
}
