using System.Reflection;
using Google.Api;
using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>
/// Every call of the gRPC API has its HTTP form (#347): a unary or server-streaming call through JSON transcoding
/// (<c>google.api.http</c>), a call that takes a stream from the client a hand-written form or a stated exception.
/// The calls are read from the descriptors of the assembly, so a new service or call is held without being named
/// here.
/// </summary>
public sealed class EveryRpcHasItsHttpFormTests
{
    // The calls that take a stream of messages from the client, which transcoding does not carry: their HTTP form is
    // a WebSocket around the same rpc, which they do not have yet (#352).
    private static readonly HashSet<string> WithoutHttpForm =
    [
        "klsurgewave.ProducerService.ProduceBatch",
        "klsurgewave.ProducerService.ProduceStream",
        "klsurgewave.ConsumerService.ConsumeStream",
    ];

    private static readonly IReadOnlyList<MethodDescriptor> Calls =
    [
        .. typeof(ClusterService).Assembly.GetTypes()
            .Select(type => type.GetProperty("Descriptor", BindingFlags.Public | BindingFlags.Static))
            .Where(property => property?.PropertyType == typeof(FileDescriptor))
            .Select(property => (FileDescriptor)property!.GetValue(null)!)
            .SelectMany(file => file.Services)
            .SelectMany(service => service.Methods)
            .OrderBy(call => call.FullName, StringComparer.Ordinal),
    ];

    [Fact]
    public void TheCallsOfEveryServiceAreFound()
    {
        // The reading itself is held: a test over no calls would hold nothing.
        var services = Calls.Select(call => call.Service.Name).Distinct().ToList();

        Assert.Contains("ClusterService", services);
        Assert.Contains("SchemaRegistryService", services);
        Assert.True(services.Count >= 11, $"found {string.Join(", ", services)}");
    }

    [Fact]
    public void ACallThatTranscodingCarriesHasAnHttpRule()
    {
        var without = Calls
            .Where(call => !call.IsClientStreaming && Rule(call) is null)
            .Select(call => call.FullName);

        Assert.Empty(without);
    }

    [Fact]
    public void ACallThatTakesAStreamFromTheClientIsAStatedException()
    {
        var takingAStream = Calls.Where(call => call.IsClientStreaming).Select(call => call.FullName).ToHashSet();

        // Neither a call that is not named, nor a name that is no such call any more.
        Assert.Equal(WithoutHttpForm.Order(StringComparer.Ordinal), takingAStream.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void ARuleCarriesWhatTheVerbAllows()
    {
        foreach (var call in Calls)
        {
            foreach (var rule in Rules(call))
            {
                var (verb, path) = VerbAndPath(rule);
                Assert.True(path.StartsWith("/v3/", StringComparison.Ordinal), $"{call.FullName}: {path}");

                // A body with GET or DELETE is dropped on the way by proxies and clients.
                if (verb is "GET" or "DELETE")
                    Assert.True(rule.Body.Length == 0, $"{call.FullName}: {verb} {path} has the body \"{rule.Body}\"");

                // Every field the path names is a field of the request.
                foreach (var field in FieldsOf(path))
                    Assert.True(Has(call.InputType, field), $"{call.FullName}: {path} names {field}");
            }
        }
    }

    [Fact]
    public void NoTwoCallsShareARoute()
    {
        // Two paths that differ in the names of their fields only are one route.
        var shared = Calls
            .SelectMany(call => Rules(call).Select(rule => (Call: call.FullName, Route: Route(rule))))
            .GroupBy(entry => entry.Route, StringComparer.Ordinal)
            .Where(group => group.Count() > 1)
            .Select(group => $"{group.Key}: {string.Join(", ", group.Select(entry => entry.Call))}");

        Assert.Empty(shared);
    }

    private static HttpRule? Rule(MethodDescriptor call) =>
        call.GetOptions()?.GetExtension(AnnotationsExtensions.Http) is { PatternCase: not HttpRule.PatternOneofCase.None } rule
            ? rule
            : null;

    private static IEnumerable<HttpRule> Rules(MethodDescriptor call) =>
        Rule(call) is { } rule ? [rule, .. rule.AdditionalBindings] : [];

    private static (string Verb, string Path) VerbAndPath(HttpRule rule) => rule.PatternCase switch
    {
        HttpRule.PatternOneofCase.Get => ("GET", rule.Get),
        HttpRule.PatternOneofCase.Post => ("POST", rule.Post),
        HttpRule.PatternOneofCase.Put => ("PUT", rule.Put),
        HttpRule.PatternOneofCase.Delete => ("DELETE", rule.Delete),
        HttpRule.PatternOneofCase.Patch => ("PATCH", rule.Patch),
        _ => throw new InvalidOperationException($"A rule with the pattern {rule.PatternCase}."),
    };

    private static string Route(HttpRule rule)
    {
        var (verb, path) = VerbAndPath(rule);
        var segments = path.Split('/').Select(segment => segment.StartsWith('{') ? "{}" : segment);
        return $"{verb} {string.Join('/', segments)}";
    }

    private static IEnumerable<string> FieldsOf(string path) =>
        path.Split('/').Where(segment => segment.StartsWith('{')).Select(segment => segment.Trim('{', '}'));

    // A field of the request, or of a message in it where the path names one as "resource.name".
    private static bool Has(MessageDescriptor message, string field)
    {
        MessageDescriptor? current = message;
        foreach (var name in field.Split('.'))
        {
            if (current?.FindFieldByName(name) is not { } found)
                return false;
            current = found.FieldType == FieldType.Message ? found.MessageType : null;
        }

        return true;
    }
}
