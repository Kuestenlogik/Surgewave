using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>What a tool was called with: the messages of the request, and how much of the answer is asked for.</summary>
/// <param name="Requests">The request, or the messages of a call that takes a stream of them.</param>
/// <param name="PageSize">The entries of a page, or the messages to wait for.</param>
/// <param name="Offset">Where the page begins.</param>
/// <param name="Wait">How long to wait for the messages of a stream.</param>
internal sealed record McpArguments(IReadOnlyList<IMessage> Requests, int PageSize, int Offset, TimeSpan Wait)
{
    internal const string Messages = "messages";
    internal const string PageSizeName = "pageSize";
    internal const string PageToken = "pageToken";
    internal const string WaitMs = "waitMs";

    internal const int DefaultPageSize = 100;
    internal const int DefaultMessages = 10;
    internal const int MaxPageSize = 1000;
    internal const int DefaultWaitMs = 5000;
    internal const int MaxWaitMs = 60_000;

    /// <summary>Reads the arguments of a call of <paramref name="tool"/>.</summary>
    /// <exception cref="ArgumentException">An argument is not one of the tool, or not of its type.</exception>
    internal static McpArguments Read(McpTool tool, IEnumerable<KeyValuePair<string, JsonElement>> arguments)
    {
        var streams = tool.Call.IsServerStreaming;
        var pageSize = streams ? DefaultMessages : DefaultPageSize;
        var offset = 0;
        var wait = DefaultWaitMs;

        // The names of the paging in the spelling of the proto as well, as the fields of the request take both.
        var fields = new JsonObject();
        foreach (var (name, value) in arguments)
        {
            switch (name)
            {
                case PageSizeName or "page_size" when tool.IsPaged || streams:
                    pageSize = Number(name, value, 1, MaxPageSize);
                    break;
                case PageToken or "page_token" when tool.IsPaged:
                    offset = OffsetOf(value);
                    break;
                case WaitMs or "wait_ms" when streams:
                    wait = Number(name, value, 0, MaxWaitMs);
                    break;
                default:
                    fields[name] = JsonNode.Parse(value.GetRawText());
                    break;
            }
        }

        return new McpArguments(
            tool.Call.IsClientStreaming ? ReadMessages(tool, fields) : [Parse(tool, fields)],
            pageSize, offset, TimeSpan.FromMilliseconds(wait));
    }

    private static List<IMessage> ReadMessages(McpTool tool, JsonObject fields)
    {
        if (fields.Count != 1 || fields[Messages] is not JsonArray messages)
            throw new ArgumentException($"The tool takes \"{Messages}\", an array of the messages to send, and nothing else.");
        return [.. messages.Select(message => Parse(tool, message as JsonObject
            ?? throw new ArgumentException($"Each of \"{Messages}\" is an object.")))];
    }

    private static IMessage Parse(McpTool tool, JsonObject fields)
    {
        try
        {
            return tool.Call.InputType.Parser.ParseJson(fields.ToJsonString());
        }
        // Both of the parser's exceptions, for what is no JSON of the message and for what is no JSON.
        catch (IOException ex)
        {
            throw new ArgumentException(ex.Message, ex);
        }
    }

    private static int Number(string name, JsonElement value, int minimum, int maximum) =>
        value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var number) && number >= minimum && number <= maximum
            ? number
            : throw new ArgumentException($"\"{name}\" is a whole number from {minimum} to {maximum}.");

    private static int OffsetOf(JsonElement token) => token.ValueKind switch
    {
        JsonValueKind.Null => 0,
        JsonValueKind.String when token.GetString() is "" => 0,
        JsonValueKind.String when int.TryParse(token.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out var offset) => offset,
        _ => throw new ArgumentException($"\"{PageToken}\" is the nextPageToken of an earlier answer."),
    };
}
