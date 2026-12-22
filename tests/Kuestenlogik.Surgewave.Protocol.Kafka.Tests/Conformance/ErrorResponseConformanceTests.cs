using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests.Conformance;

/// <summary>
/// The answer to a request that failed in its handler (#288), for every API and version the broker takes: the request
/// is written as Kafka's schema declares it, and the error response to it read back as Kafka's schema declares that.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ErrorResponseConformanceTests
{
    private const long UnknownServerError = -1;

    private static readonly string SchemaDirectory = Path.Combine(AppContext.BaseDirectory, "KafkaSchemas");

    private static readonly Dictionary<short, KafkaMessageSchema> ResponseSchemas = Directory
        .GetFiles(SchemaDirectory, "*Response.json")
        .Select(KafkaMessageSchema.Load)
        .ToDictionary(s => s.ApiKey);

    /// <summary>What has no error response, so that the connection is closed for it, and why.</summary>
    private static string? ClosesBecause(ApiKey api, short version) => (api, version) switch
    {
        (ApiKey.SaslHandshake or ApiKey.SaslAuthenticate, _) => "a fault of the broker's is no answer to a login",
        (ApiKey.DescribeLogDirs, < 3) => "the response has no place for an error that is not a directory's",
        _ => null,
    };

    [Theory]
    [MemberData(nameof(RequestSchemaConformanceTests.AdvertisedRequests), MemberType = typeof(RequestSchemaConformanceTests))]
    public void AFailedRequestIsAnsweredWithAnErrorTheClientCanRead(string request, short apiKey, short version)
    {
        var (response, asked) = ErrorTo(apiKey, version, new InvalidOperationException("a secret of the broker's"));
        if (ClosesBecause((ApiKey)apiKey, version) is not null)
        {
            Assert.Null(response);
            return;
        }

        Assert.True(response is not null, $"{request} v{version}: no error response");
        var answer = Read(response, apiKey, version);

        var errors = new List<(string Path, long Code)>();
        CollectErrors(answer, string.Empty, errors);
        Assert.NotEmpty(errors);
        Assert.All(errors, error => Assert.True(error.Code == UnknownServerError, $"{request} v{version}: {error.Path} is {error.Code}"));

        // Either the whole request failed, or the response names what the request named.
        if (!answer.Fields.ContainsKey("ErrorCode"))
        {
            var named = new HashSet<object>();
            CollectValues(asked, named);
            var names = new List<(string Path, object Value)>();
            CollectNames(answer, string.Empty, names);
            Assert.True(names.Count > 0 || (ApiKey)apiKey is ApiKey.CreateAcls or ApiKey.DeleteAcls, $"{request} v{version}: the response names nothing");
            Assert.All(names, name => Assert.True(named.Contains(name.Value), $"{request} v{version}: {name.Path} is {name.Value}, which the request does not name"));
        }
    }

    /// <summary>The layouts the broker carries are those of Kafka's definitions; the script that writes them was run.</summary>
    [Fact]
    public void TheLayoutsAreThoseOfTheSchemas()
    {
        foreach (var file in Directory.GetFiles(SchemaDirectory, "*.json"))
        {
            var schema = KafkaMessageSchema.Load(file);
            Assert.True(MessageLayouts.Of((ApiKey)schema.ApiKey) is not null, $"{schema.Name} is missing: run scripts/generate-kafka-message-layouts.mjs");
            var (request, response) = MessageLayouts.Of((ApiKey)schema.ApiKey)!.Value;
            var layout = schema.Type == "request" ? request : response;

            Assert.Equal(schema.Name, layout.Name);
            Assert.Equal((schema.FlexibleVersions.Lowest, schema.FlexibleVersions.Highest), (layout.Flexible.Min, layout.Flexible.Max));
            Assert.Equal(Lines(schema.Fields), Lines(layout.Fields));
        }

        static List<string> Lines(IEnumerable<object> fields) => [.. fields.SelectMany(field => field switch
        {
            SchemaField f => Lines(f.StructFields ?? []).Select(line => $"{f.Name}/{line}")
                .Prepend($"{f.Name} {(f.StructFields is null ? f.ElementType ?? f.Type : "struct")} {f.IsArray} {f.Versions.Lowest}-{f.Versions.Highest} {f.NullableVersions.Lowest}-{f.NullableVersions.Highest} {f.Tag >= 0}"),
            FieldLayout f => Lines(f.Fields).Select(line => $"{f.Name}/{line}")
                .Prepend($"{f.Name} {f.Type} {f.IsArray} {f.Versions.Min}-{f.Versions.Max} {f.Nullable.Min}-{f.Nullable.Max} {f.IsTagged}"),
            _ => throw new NotSupportedException(),
        })];
    }

    /// <summary>A client gets no word of what went wrong inside the broker, and that it can try again where it can.</summary>
    [Fact]
    public void ATimeoutIsAnErrorTheClientRetriesOn()
    {
        var (response, _) = ErrorTo((short)ApiKey.CreateTopics, 7, new TimeoutException("no answer from the controller at 10.0.0.7"));

        var topic = (ExpectedStruct)Assert.Single(((ExpectedArray)Read(response!, (short)ApiKey.CreateTopics, 7).Fields["Topics"]).Elements);
        Assert.Equal((long)ErrorCode.RequestTimedOut, topic.Fields["ErrorCode"]);
        Assert.Equal("The request timed out.", topic.Fields["ErrorMessage"]);
    }

    [Theory]
    [InlineData(typeof(OperationCanceledException))]
    [InlineData(typeof(ObjectDisposedException))]
    public void WhatAStoppingBrokerThrowsIsNoAnswer(Type exception)
    {
        var thrown = exception == typeof(ObjectDisposedException) ? new ObjectDisposedException("log") : new OperationCanceledException() as Exception;
        Assert.Null(ErrorTo((short)ApiKey.Metadata, 12, thrown).Response);
    }

    private static (ErrorResponse? Response, ExpectedStruct Asked) ErrorTo(short apiKey, short version, Exception exception)
    {
        var schema = RequestSchemaConformanceTests.SchemaOf((ApiKey)apiKey);
        var (body, asked) = SchemaMessageEncoder.Encode(schema, version);
        var message = RequestSchemaConformanceTests.WithHeader(apiKey, version, schema.FlexibleVersions.Contains(version), body);
        // A request sits in a rented buffer that is longer than the request.
        var rented = new byte[message.Length + 64];
        message.CopyTo(rented, 0);
        return (ErrorResponse.For(KafkaProtocolHandler.ParseRequest(rented, message.Length), rented, message.Length, exception), asked);
    }

    private static ExpectedStruct Read(ErrorResponse response, short apiKey, short version)
    {
        var writer = new KafkaProtocolWriter();
        response.WriteTo(writer);
        var bytes = writer.ToArray();
        Assert.Equal([0, 0, 16, 146], bytes[..4]); // correlation id 4242
        var schema = ResponseSchemas[apiKey];
        var headerTags = schema.FlexibleVersions.Contains(version) && apiKey != (short)ApiKey.ApiVersions;
        var (answer, remaining) = SchemaMessageDecoder.Decode(schema, version, bytes, headerTags ? 5 : 4);
        Assert.Equal(0, remaining);
        return answer;
    }

    private static void CollectErrors(ExpectedStruct value, string path, List<(string, long)> errors)
    {
        foreach (var (name, field) in value.Fields)
        {
            if (name is "ErrorCode" or "PartitionErrorCode")
                errors.Add((path + name, (long)field));
            foreach (var element in Structs(field))
                CollectErrors(element, $"{path}{name}.", errors);
        }
    }

    /// <summary>The fields that say what an error is about.</summary>
    private static void CollectNames(ExpectedStruct value, string path, List<(string, object)> names)
    {
        foreach (var (name, field) in value.Fields)
        {
            if (name is "Name" or "Topic" or "TopicName" or "TopicId" or "GroupId" or "Key" or "ResourceName" or "User" or "TransactionalId"
                or "EntityType" or "EntityName" or "Index" or "PartitionIndex" or "PartitionId"
                && field is not -1L && !field.Equals(Guid.Empty)) // not known: the request had only the topic's name
                names.Add((path + name, field));
            foreach (var element in Structs(field))
                CollectNames(element, $"{path}{name}.", names);
        }
    }

    private static void CollectValues(ExpectedStruct value, HashSet<object> values)
    {
        foreach (var field in value.Fields.Values)
        {
            values.Add(field);
            if (field is ExpectedArray array)
                values.UnionWith(array.Elements);
            foreach (var element in Structs(field))
                CollectValues(element, values);
        }
    }

    private static IEnumerable<ExpectedStruct> Structs(object field) => field switch
    {
        ExpectedStruct inner => [inner],
        ExpectedArray array => array.Elements.OfType<ExpectedStruct>(),
        _ => [],
    };
}
