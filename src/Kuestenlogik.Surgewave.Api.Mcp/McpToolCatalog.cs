using System.Reflection;
using System.Text;
using Google.Api;
using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc;
using ModelContextProtocol.Protocol;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>A tool of the MCP server: one call of the gRPC API.</summary>
/// <param name="Call">The call.</param>
/// <param name="Verb">The HTTP verb of its REST form.</param>
/// <param name="IsPaged">Whether its answer is handed out in pages.</param>
/// <param name="Definition">The tool as a client sees it.</param>
internal sealed record McpTool(MethodDescriptor Call, string Verb, bool IsPaged, Tool Definition);

/// <summary>
/// The tools, read from the descriptors of the gRPC API: a new call has its tool without being named here.
/// </summary>
internal static class McpToolCatalog
{
    /// <summary>
    /// The calls without a tool: a tool is asked once and answers once, and these two are a conversation. What they do
    /// is there as <c>producer_produce_batch</c> and <c>consumer_consume</c>.
    /// </summary>
    internal static readonly IReadOnlySet<string> WithoutTool = new HashSet<string>(StringComparer.Ordinal)
    {
        "klsurgewave.ProducerService.ProduceStream",
        "klsurgewave.ConsumerService.ConsumeStream",
    };

    /// <summary>Every call of the gRPC API.</summary>
    internal static readonly IReadOnlyList<MethodDescriptor> Calls =
    [
        .. typeof(ClusterService).Assembly.GetTypes()
            .Select(type => type.GetProperty("Descriptor", BindingFlags.Public | BindingFlags.Static))
            .Where(property => property?.PropertyType == typeof(FileDescriptor))
            .Select(property => (FileDescriptor)property!.GetValue(null)!)
            .SelectMany(file => file.Services)
            .SelectMany(service => service.Methods)
            .OrderBy(call => call.FullName, StringComparer.Ordinal),
    ];

    /// <summary>The tools, by service and call.</summary>
    internal static readonly IReadOnlyList<McpTool> Tools =
        [.. Calls.Where(call => !WithoutTool.Contains(call.FullName)).Select(ToolOf)];

    private static readonly Dictionary<string, McpTool> ByName =
        Tools.ToDictionary(tool => tool.Definition.Name, StringComparer.Ordinal);

    /// <summary>The tool called <paramref name="name"/>, or null.</summary>
    internal static McpTool? Find(string name) => ByName.GetValueOrDefault(name);

    /// <summary><c>ClusterService.DescribeQuorum</c> is <c>cluster_describe_quorum</c>.</summary>
    internal static string NameOf(MethodDescriptor call)
    {
        var service = call.Service.Name;
        if (service.EndsWith("Service", StringComparison.Ordinal))
            service = service[..^"Service".Length];
        return $"{SnakeCase(service)}_{SnakeCase(call.Name)}";
    }

    private static McpTool ToolOf(MethodDescriptor call)
    {
        var options = call.GetOptions();
        var (verb, path) = RestFormOf(options);
        var reads = verb == "GET" || options?.IdempotencyLevel == MethodOptions.Types.IdempotencyLevel.NoSideEffects;
        // A page is cut from the whole answer, so the call is made anew for each: only one that changes nothing is.
        var paged = verb == "GET" && !call.IsServerStreaming && McpPaging.CanPage(call);

        var description = new StringBuilder(ProtoComments.Of(call.FullName) ?? $"Calls {call.Name}.");
        if (paged)
            description.Append(" The answer comes in pages.");
        if (call.IsServerStreaming)
            description.Append(" As a tool it returns what arrives until pageSize messages or waitMs are reached.");
        description.Append($" ({call.Service.Name}.{call.Name}{(path is null ? "" : $", {verb} {path}")})");

        return new McpTool(call, verb, paged, new Tool
        {
            Name = NameOf(call),
            Title = Words(call.Name),
            Description = description.ToString(),
            InputSchema = McpSchema.OfArguments(call, paged),
            Annotations = new ToolAnnotations
            {
                ReadOnlyHint = reads,
                DestructiveHint = !reads,
                IdempotentHint = reads || verb is "PUT" or "DELETE",
                OpenWorldHint = false,
            },
        });
    }

    // The binding without the cluster id is the one that is written by hand, and it comes last.
    private static (string Verb, string? Path) RestFormOf(MethodOptions? options)
    {
        var rule = options?.GetExtension(AnnotationsExtensions.Http);
        if (rule is { AdditionalBindings: [.., var last] })
            rule = last;
        return rule?.PatternCase switch
        {
            HttpRule.PatternOneofCase.Get => ("GET", rule.Get),
            HttpRule.PatternOneofCase.Put => ("PUT", rule.Put),
            HttpRule.PatternOneofCase.Delete => ("DELETE", rule.Delete),
            HttpRule.PatternOneofCase.Patch => ("PATCH", rule.Patch),
            HttpRule.PatternOneofCase.Post => ("POST", rule.Post),
            _ => ("POST", null),
        };
    }

    private static string SnakeCase(string name) => Split(name, '_', char.ToLowerInvariant);

    private static string Words(string name) => name[..1] + Split(name, ' ', char.ToLowerInvariant)[1..];

    private static string Split(string name, char separator, Func<char, char> convert)
    {
        var split = new StringBuilder(name.Length + 4);
        for (var i = 0; i < name.Length; i++)
        {
            if (i > 0 && char.IsUpper(name[i]))
                split.Append(separator);
            split.Append(convert(name[i]));
        }
        return split.ToString();
    }
}
