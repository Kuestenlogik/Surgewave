using System.Buffers.Binary;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests.Conformance;

/// <summary>
/// Every request the broker takes, at every version, sent to a broker with ACLs by a client that has no right at all. It
/// is told so wherever its API has a place for it, and the broker neither does nor tells it anything. Only Produce and
/// Fetch asked for rights: a client without any created and deleted topics, changed configurations and ACLs, read the
/// offsets of groups and joined them.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class RequestsWithoutRightsTests(RequestsWithoutRightsTests.Brokers brokers) : IClassFixture<RequestsWithoutRightsTests.Brokers>
{
    private static readonly Dictionary<short, KafkaMessageSchema> ResponseSchemas = Directory
        .GetFiles(Path.Combine(AppContext.BaseDirectory, "KafkaSchemas"), "*Response.json")
        .Select(KafkaMessageSchema.Load)
        .ToDictionary(s => s.ApiKey);

    private static readonly HashSet<long> Refusals =
    [
        (long)ErrorCode.TopicAuthorizationFailed, (long)ErrorCode.GroupAuthorizationFailed, (long)ErrorCode.ClusterAuthorizationFailed,
        (long)ErrorCode.TransactionalIdAuthorizationFailed,
    ];

    /// <summary>What takes no right, or tells nothing, and why.</summary>
    private static string? OpenBecause(ApiKey api, short version) => api switch
    {
        ApiKey.ApiVersions or ApiKey.SaslHandshake or ApiKey.SaslAuthenticate => "asked before a client can have a right",
        ApiKey.DescribeCluster => "names the brokers a client connects to",
        ApiKey.GetTelemetrySubscriptions or ApiKey.PushTelemetry => "a client's own metrics",
        ApiKey.CreateDelegationToken when version < 3 => "asks for the client's own token, not for one of somebody else",
        ApiKey.RenewDelegationToken or ApiKey.ExpireDelegationToken or ApiKey.DescribeDelegationToken
            => "answered that this broker has no delegation tokens",
        ApiKey.ListGroups or ApiKey.ListTransactions => "the list leaves out what the client may not see",
        _ => null,
    };

    [Theory(Timeout = 60_000)]
    [MemberData(nameof(RequestSchemaConformanceTests.AdvertisedRequests), MemberType = typeof(RequestSchemaConformanceTests))]
    public async Task AClientWithoutAnyRightIsRefused(string request, short apiKey, short version)
    {
        var frame = await AskAsync(brokers.WithAcls, apiKey, version, TestContext.Current.CancellationToken);
        if ((ApiKey)apiKey == ApiKey.DescribeLogDirs && version < 3)
        {
            // Its answer has no place for the refusal.
            Assert.Null(frame);
            return;
        }

        Assert.True(frame is not null, $"{request} v{version}: the connection was closed");
        if (OpenBecause((ApiKey)apiKey, version) is not null)
            return;

        var errors = new List<(string Path, long Code)>();
        Collect(Read(frame, apiKey, version), string.Empty, errors);
        // A topic that is asked for by an id nobody has is not one the client lacks a right to.
        var other = errors.Where(e => !Refusals.Contains(e.Code) && e.Code != (long)ErrorCode.UnknownTopicId).ToList();
        if (errors.Exists(e => Refusals.Contains(e.Code)))
            other.RemoveAll(e => e.Code == 0 && e.Path == "ErrorCode");
        Assert.True(errors.Count > 0 || (ApiKey)apiKey == ApiKey.Metadata, $"{request} v{version}: no error at all");
        Assert.True(other.Count == 0, $"{request} v{version}: {string.Join(", ", other)}");
    }

    /// <summary>The names of topics are not told to who may not see them, whichever way it asks for all.</summary>
    [Theory(Timeout = 60_000)]
    [InlineData((short)0)]
    [InlineData((short)12)]
    public async Task TheListOfAllTopicsLeavesOutWhatTheClientMayNotSee(short version)
    {
        await brokers.WithAcls.LogManager.CreateTopicAsync($"hidden-{version}", 1, cancellationToken: TestContext.Current.CancellationToken);
        // Version 0 asks for all with an empty array, later ones with none; both flexible bodies end with their flags.
        byte[] body = version == 0 ? [0, 0, 0, 0] : [0, 1, 0, 0];
        var frame = await AskAsync(brokers.WithAcls, (short)ApiKey.Metadata, version, TestContext.Current.CancellationToken,
            RequestSchemaConformanceTests.WithHeader((short)ApiKey.Metadata, version, version >= 9, body));

        var answer = Read(frame!, (short)ApiKey.Metadata, version);
        Assert.Empty(((ExpectedArray)answer.Fields["Topics"]).Elements);
        Assert.NotEmpty(((ExpectedArray)answer.Fields["Brokers"]).Elements);
    }

    /// <summary>
    /// With SASL on, and nobody let in without, a request before the client signed in ends the connection, as it does with
    /// Kafka. The broker took every request of a client that never signed in.
    /// </summary>
    [Theory(Timeout = 60_000)]
    [MemberData(nameof(NewestRequests))]
    public async Task ABrokerWithSaslTakesNothingBeforeTheClientSignedIn(short apiKey, short version)
    {
        var frame = await AskAsync(brokers.WithSasl, apiKey, version, TestContext.Current.CancellationToken);

        if ((ApiKey)apiKey is ApiKey.ApiVersions or ApiKey.SaslHandshake or ApiKey.SaslAuthenticate)
            Assert.NotNull(frame);
        else
            Assert.Null(frame);
    }

    /// <summary>AllowAnonymous lets clients stay as they are while others sign in already.</summary>
    [Fact(Timeout = 60_000)]
    public async Task WhereAnonymousClientsAreAllowed_TheyAreServed()
        => Assert.NotNull(await AskAsync(brokers.WithSaslAndAnonymous, (short)ApiKey.Metadata, 12, TestContext.Current.CancellationToken));

    public static TheoryData<short, short> NewestRequests()
    {
        var data = new TheoryData<short, short>();
        foreach (var api in ProtocolVersions.Advertised.Concat(ProtocolVersions.Unadvertised))
        {
            if (RequestSchemaConformanceTests.HasSchema(api.ApiKey))
                data.Add((short)api.ApiKey, api.Max);
        }
        return data;
    }

    /// <summary>The answer without its size, or null when the broker closed the connection.</summary>
    private static async Task<byte[]?> AskAsync(SurgewaveRuntime broker, short apiKey, short version, CancellationToken ct, byte[]? message = null)
    {
        if (message is null)
        {
            var schema = RequestSchemaConformanceTests.SchemaOf((ApiKey)apiKey);
            message = RequestSchemaConformanceTests.WithHeader(
                apiKey, version, schema.FlexibleVersions.Contains(version), SchemaMessageEncoder.Encode(schema, version).Body);
        }

        var frame = new byte[4 + message.Length];
        BinaryPrimitives.WriteInt32BigEndian(frame, message.Length);
        message.CopyTo(frame, 4);

        using var client = new TcpClient();
        await client.ConnectAsync(broker.Host, broker.Port, ct);
        var stream = client.GetStream();
        await stream.WriteAsync(frame, ct);
        var size = new byte[4];
        try
        {
            if (await stream.ReadAtLeastAsync(size, size.Length, throwOnEndOfStream: false, ct) < size.Length)
                return null;
        }
        catch (IOException)
        {
            return null;
        }
        var answer = new byte[BinaryPrimitives.ReadInt32BigEndian(size)];
        await stream.ReadExactlyAsync(answer, ct);
        return answer;
    }

    private static ExpectedStruct Read(byte[] frame, short apiKey, short version)
    {
        var schema = ResponseSchemas[apiKey];
        var (answer, remaining) = SchemaMessageDecoder.Decode(schema, version, frame, schema.FlexibleVersions.Contains(version) ? 5 : 4);
        Assert.Equal(0, remaining);
        return answer;
    }

    private static void Collect(ExpectedStruct value, string path, List<(string, long)> errors)
    {
        foreach (var (name, field) in value.Fields)
        {
            if (name is "ErrorCode" or "PartitionErrorCode")
                errors.Add((path + name, (long)field));
            IEnumerable<object> inner = field is ExpectedArray array ? array.Elements : [field];
            foreach (var element in inner.OfType<ExpectedStruct>())
                Collect(element, $"{path}{name}.", errors);
        }
    }

    public sealed class Brokers : IAsyncLifetime
    {
        public SurgewaveRuntime WithAcls { get; private set; } = null!;
        public SurgewaveRuntime WithSasl { get; private set; } = null!;
        public SurgewaveRuntime WithSaslAndAnonymous { get; private set; } = null!;

        public async ValueTask InitializeAsync()
        {
            WithAcls = await StartAsync(("Security:AclEnabled", "true"));
            WithSasl = await StartAsync(("Security:SaslEnabled", "true"), ("Security:Users:0", "app:word"));
            WithSaslAndAnonymous = await StartAsync(
                ("Security:SaslEnabled", "true"), ("Security:Users:0", "app:word"), ("Security:AllowAnonymous", "true"));
        }

        public async ValueTask DisposeAsync()
        {
            await WithAcls.DisposeAsync();
            await WithSasl.DisposeAsync();
            await WithSaslAndAnonymous.DisposeAsync();
        }

        private static Task<SurgewaveRuntime> StartAsync(params (string Key, string Value)[] settings)
            => SurgewaveRuntime.CreateBuilder()
                .WithConfiguration(new ConfigurationBuilder()
                    .AddInMemoryCollection(settings.Select(s => KeyValuePair.Create($"Broker:{s.Key}", (string?)s.Value)))
                    .Build().GetSection("Broker"))
                .WithPort(0)
                .WithStorageEngine(StorageEngines.Memory)
                .Build()
                .StartAsync(TestContext.Current.CancellationToken);
    }
}
