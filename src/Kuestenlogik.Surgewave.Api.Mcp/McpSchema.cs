using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf.Reflection;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// The arguments of a tool as JSON Schema: the fields of the request in their JSON form, which is that of the REST API.
/// </summary>
internal static class McpSchema
{
    /// <summary>The arguments of the tool for <paramref name="call"/>.</summary>
    internal static JsonElement OfArguments(MethodDescriptor call, bool paged)
    {
        JsonObject schema;
        if (call.IsClientStreaming)
        {
            schema = new JsonObject
            {
                ["type"] = "object",
                ["properties"] = new JsonObject
                {
                    [McpArguments.Messages] = new JsonObject
                    {
                        ["type"] = "array",
                        ["description"] = "The messages to send, in this order.",
                        ["items"] = OfMessage(call.InputType, []),
                    },
                },
                ["required"] = new JsonArray(McpArguments.Messages),
                ["additionalProperties"] = false,
            };
        }
        else
        {
            schema = OfMessage(call.InputType, []);
        }

        var properties = schema["properties"]!.AsObject();
        if (paged || call.IsServerStreaming)
        {
            properties[McpArguments.PageSizeName] = Number(
                call.IsServerStreaming
                    ? "How many messages to wait for."
                    : "How many entries of each list of the answer to return.",
                1, McpArguments.MaxPageSize, call.IsServerStreaming ? McpArguments.DefaultMessages : McpArguments.DefaultPageSize);
        }

        if (paged)
        {
            properties[McpArguments.PageToken] = new JsonObject
            {
                ["type"] = "string",
                ["description"] = "The nextPageToken of the page before; absent for the first page.",
            };
        }

        if (call.IsServerStreaming)
        {
            properties[McpArguments.WaitMs] = Number(
                "How long to wait for the messages, in milliseconds.", 0, McpArguments.MaxWaitMs, McpArguments.DefaultWaitMs);
        }

        return JsonSerializer.SerializeToElement(schema);
    }

    private static JsonObject Number(string description, int minimum, int maximum, int fallback) => new()
    {
        ["type"] = "integer",
        ["description"] = description,
        ["minimum"] = minimum,
        ["maximum"] = maximum,
        ["default"] = fallback,
    };

    // A message inside itself is left open: a schema without references cannot say it.
    private static JsonObject OfMessage(MessageDescriptor message, HashSet<string> within)
    {
        if (!within.Add(message.FullName))
            return new JsonObject { ["type"] = "object" };

        var properties = new JsonObject();
        foreach (var field in message.Fields.InDeclarationOrder())
        {
            var schema = OfField(field, within);
            if (ProtoComments.Of(field.FullName) is { } comment)
                schema["description"] = schema["description"] is { } format ? $"{comment} ({format})" : comment;
            properties[field.JsonName] = schema;
        }
        within.Remove(message.FullName);

        return new JsonObject
        {
            ["type"] = "object",
            ["properties"] = properties,
            ["additionalProperties"] = false,
        };
    }

    private static JsonObject OfField(FieldDescriptor field, HashSet<string> within)
    {
        if (field.IsMap)
        {
            return new JsonObject
            {
                ["type"] = "object",
                ["additionalProperties"] = OfValue(field.MessageType.FindFieldByNumber(2), within),
            };
        }

        return field.IsRepeated
            ? new JsonObject { ["type"] = "array", ["items"] = OfValue(field, within) }
            : OfValue(field, within);
    }

    private static JsonObject OfValue(FieldDescriptor field, HashSet<string> within) => field.FieldType switch
    {
        FieldType.Message or FieldType.Group => OfMessage(field.MessageType, within),
        FieldType.Enum => new JsonObject
        {
            ["type"] = "string",
            ["enum"] = new JsonArray([.. field.EnumType.Values.Select(value => JsonValue.Create(value.Name))]),
        },
        FieldType.Bool => new JsonObject { ["type"] = "boolean" },
        FieldType.String => new JsonObject { ["type"] = "string" },
        FieldType.Bytes => new JsonObject
        {
            ["type"] = "string",
            ["contentEncoding"] = "base64",
            ["description"] = "base64",
        },
        FieldType.Double or FieldType.Float => new JsonObject { ["type"] = "number" },
        // JSON numbers lose digits beyond 2^53; the JSON form of protobuf takes these as strings as well.
        FieldType.Int64 or FieldType.UInt64 or FieldType.SInt64 or FieldType.Fixed64 or FieldType.SFixed64 =>
            new JsonObject { ["type"] = new JsonArray("integer", "string") },
        _ => new JsonObject { ["type"] = "integer" },
    };
}
