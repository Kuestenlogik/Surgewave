using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Microsoft.AspNetCore.Http;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>Answers the call of a tool with the call of the gRPC API behind it.</summary>
internal sealed class McpToolHandler(BrokerCalls calls, IHttpContextAccessor accessor)
{
    // As the REST API writes it: a field with its default value is there, not left out.
    private static readonly JsonFormatter Formatter = new(JsonFormatter.Settings.Default.WithFormatDefaultValues(true));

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

        var answer = await calls.InvokeAsync(caller, tool, arguments, cancellationToken).ConfigureAwait(false);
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

    private static JsonObject ToJson(IMessage message) => JsonNode.Parse(Formatter.Format(message))!.AsObject();

    // Most calls say in their answer what went wrong, and end well as calls.
    private static bool IsRefusal(IMessage message) =>
        message.Descriptor.FindFieldByName("status") is { IsRepeated: false } field
        && field.Accessor.GetValue(message) is ResponseStatus { ErrorCode: not ErrorCode.None };

    private static CallToolResult Failed(StatusCode code, string reason) => new()
    {
        Content = [new TextContentBlock { Text = $"{code}: {reason}" }],
        IsError = true,
    };
}
