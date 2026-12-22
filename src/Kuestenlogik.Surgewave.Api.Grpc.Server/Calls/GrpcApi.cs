using System.Reflection;
using System.Text;
using Google.Api;
using Google.Protobuf;
using Google.Protobuf.Reflection;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;

/// <summary>
/// The calls of the gRPC API as its descriptors have them, for what is offered beside gRPC: a new call is found there
/// without being named.
/// </summary>
public static class GrpcApi
{
    /// <summary>
    /// The JSON form of the messages, as the REST API writes it: a field with its default value is there, not left out.
    /// </summary>
    public static readonly JsonFormatter Json = new(JsonFormatter.Settings.Default.WithFormatDefaultValues(true));

    /// <summary>Every call, by service and name.</summary>
    public static IReadOnlyList<MethodDescriptor> Calls { get; } =
    [
        .. typeof(ClusterService).Assembly.GetTypes()
            .Select(type => type.GetProperty("Descriptor", BindingFlags.Public | BindingFlags.Static))
            .Where(property => property?.PropertyType == typeof(FileDescriptor))
            .Select(property => (FileDescriptor)property!.GetValue(null)!)
            .SelectMany(file => file.Services)
            .SelectMany(service => service.Methods)
            .OrderBy(call => call.FullName, StringComparer.Ordinal),
    ];

    /// <summary>
    /// The verb and the path of the REST form of <paramref name="call"/>. Without one the path is null, and the verb
    /// that of a call that reads or changes.
    /// </summary>
    public static (string Verb, string? Path) RestFormOf(MethodDescriptor call)
    {
        ArgumentNullException.ThrowIfNull(call);
        var rule = call.GetOptions()?.GetExtension(AnnotationsExtensions.Http);
        // The binding without the cluster id is the one that is written by hand, and it comes last.
        if (rule is { AdditionalBindings: [.., var last] })
            rule = last;
        return rule?.PatternCase switch
        {
            HttpRule.PatternOneofCase.Get => ("GET", rule.Get),
            HttpRule.PatternOneofCase.Put => ("PUT", rule.Put),
            HttpRule.PatternOneofCase.Delete => ("DELETE", rule.Delete),
            HttpRule.PatternOneofCase.Patch => ("PATCH", rule.Patch),
            HttpRule.PatternOneofCase.Post => ("POST", rule.Post),
            _ => (HasNoSideEffects(call) ? "GET" : "POST", null),
        };
    }

    /// <summary>Whether <paramref name="call"/> changes nothing.</summary>
    public static bool OnlyReads(MethodDescriptor call) => HasNoSideEffects(call) || RestFormOf(call).Verb == "GET";

    /// <summary>The name of the service of <paramref name="call"/>, without "Service".</summary>
    public static string ServiceOf(MethodDescriptor call)
    {
        ArgumentNullException.ThrowIfNull(call);
        const string suffix = "Service";
        return call.Service.Name.EndsWith(suffix, StringComparison.Ordinal) ? call.Service.Name[..^suffix.Length] : call.Service.Name;
    }

    /// <summary>The words of <paramref name="name"/> in lower case: <c>DescribeQuorum</c> is <c>describe-quorum</c>.</summary>
    public static string Separate(string name, char separator)
    {
        ArgumentNullException.ThrowIfNull(name);
        var separated = new StringBuilder(name.Length + 4);
        for (var i = 0; i < name.Length; i++)
        {
            if (i > 0 && char.IsUpper(name[i]))
                separated.Append(separator);
            separated.Append(char.ToLowerInvariant(name[i]));
        }
        return separated.ToString();
    }

    private static bool HasNoSideEffects(MethodDescriptor call) =>
        call.GetOptions()?.IdempotencyLevel == MethodOptions.Types.IdempotencyLevel.NoSideEffects;
}
