using System.Globalization;
using System.Text.Json.Nodes;
using Google.Protobuf.Reflection;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// Hands out an answer in pages, which the calls themselves do not (#355): an agent has no use for a thousand topics
/// at once. The lists of an answer are cut at the same places, since two of them may name the same things side by side.
/// </summary>
internal static class McpPaging
{
    internal const string NextPageToken = "nextPageToken";

    /// <summary>Whether the answer of <paramref name="call"/> has a list, and the call no paging of its own.</summary>
    internal static bool CanPage(MethodDescriptor call) =>
        call.InputType.FindFieldByName("page_size") is null && ListsOf(call.OutputType).Any();

    /// <summary>Leaves the page of <paramref name="answer"/> that was asked for, with the token of the next one.</summary>
    internal static void Cut(JsonObject answer, MessageDescriptor type, int offset, int pageSize)
    {
        var end = (long)offset + pageSize;
        var more = false;
        foreach (var field in ListsOf(type))
        {
            if (answer[field.JsonName] is not JsonArray list)
                continue;
            more |= list.Count > end;
            answer[field.JsonName] = new JsonArray([.. list.Skip(offset).Take(pageSize).Select(entry => entry?.DeepClone())]);
        }

        if (more)
            answer[NextPageToken] = end.ToString(CultureInfo.InvariantCulture);
    }

    private static IEnumerable<FieldDescriptor> ListsOf(MessageDescriptor type) =>
        type.Fields.InDeclarationOrder().Where(field => field is { IsRepeated: true, IsMap: false });
}
