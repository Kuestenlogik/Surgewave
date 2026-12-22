using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests.Conformance;

/// <summary>
/// What a request's <c>WriteTo</c> writes — the encoders of the Kafka wire client and of tests — is what the broker's
/// own request reader reads (#248). <see cref="RequestSchemaConformanceTests"/> holds the reader against Kafka's
/// schemas and builds its own bytes, so it said nothing of the encoders: 61 of them wrote the client id as a compact
/// string, which no broker can parse, and many wrote the classic body under a flexible version.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RequestEncoderConformanceTests
{
    private const string Client = "encoder";

    private static readonly Dictionary<ApiKey, Type> RequestTypes = typeof(KafkaRequest).Assembly.GetTypes()
        .Where(type => type.IsSubclassOf(typeof(KafkaRequest)) && !type.IsAbstract)
        .ToDictionary(type => Enum.Parse<ApiKey>(type.Name[..^"Request".Length]));

    /// <summary>Every (API, version) the broker takes, advertised or not (#327), that Kafka's schema defines.</summary>
    public static TheoryData<ApiKey, short> EveryAdvertisedVersion()
    {
        var data = new TheoryData<ApiKey, short>();
        foreach (var api in ProtocolVersions.Advertised.Concat(ProtocolVersions.Unadvertised).Where(api => RequestSchemaConformanceTests.HasSchema(api.ApiKey)))
        {
            for (var version = api.Min; version <= api.Max; version++)
            {
                if (RequestSchemaConformanceTests.SchemaOf(api.ApiKey).ValidVersions.Contains(version)
                    && !RequestSchemaConformanceTests.IsLaidOutAsOlderBrokersSendIt(api.ApiKey, version))
                    data.Add(api.ApiKey, version);
            }
        }
        return data;
    }

    public static TheoryData<ApiKey> EveryRequest() => new(RequestTypes.Keys);

    /// <summary>
    /// The body the schema declares, read by the broker, written by the encoder and read again: the same request.
    /// </summary>
    [Theory]
    [MemberData(nameof(EveryAdvertisedVersion))]
    public void WhatTheEncoderWrites_TheBrokerReads(ApiKey api, short version)
    {
        var schema = RequestSchemaConformanceTests.SchemaOf(api);
        var (body, expected) = SchemaMessageEncoder.Encode(schema, version);
        var message = RequestSchemaConformanceTests.WithHeader(
            (short)api, version, schema.FlexibleVersions.Contains(version), body);
        var request = KafkaProtocolHandler.ParseRequest(message, message.Length);

        var written = request.Serialize();

        KafkaRequest read;
        try
        {
            read = KafkaProtocolHandler.ParseRequest(written, written.Length);
        }
        catch (Exception ex)
        {
            Assert.Fail($"{api} v{version}: the broker could not parse what WriteTo wrote — {ex.GetType().Name}: {ex.Message}");
            return;
        }

        Assert.Equal(request.ClientId, read.ClientId);
        Assert.Equal(request.CorrelationId, read.CorrelationId);
        Assert.Empty(ParsedValueComparer.Compare(read, expected));
        // Longer or shorter than the schema's bytes, the encoder writes a field the reader skips or leaves one out.
        Assert.Equal(message.Length, written.Length);
    }

    /// <summary>v15 took the replica id out of the body: a follower must still be known as one (KIP-903).</summary>
    [Theory]
    [InlineData(14)]
    [InlineData(15)]
    [InlineData(18)]
    public void AFollowersFetch_StillNamesItsReplica(short version)
    {
        var request = new FetchRequest
        {
            ApiKey = ApiKey.Fetch, ApiVersion = version, CorrelationId = 1, ClientId = Client,
            ReplicaId = 2, MaxWaitMs = 3, MinBytes = 4, MaxBytes = 5, Topics = [],
        };
        var written = request.Serialize();

        var read = Assert.IsType<FetchRequest>(KafkaProtocolHandler.ParseRequest(written, written.Length));

        Assert.Equal(2, version >= 15 ? read.ReplicaState?.ReplicaId : read.ReplicaId);
        Assert.Equal((3, 4, 5), (read.MaxWaitMs, read.MinBytes, read.MaxBytes));
    }

    /// <summary>Advertised or not, every request begins with the header its version calls for.</summary>
    [Theory]
    [MemberData(nameof(EveryRequest))]
    public void EveryRequest_WritesTheClientIdAsAClassicString(ApiKey api)
    {
        var request = (KafkaRequest)new SampleObjectFactory().Create(RequestTypes[api]);
        typeof(KafkaRequest).GetProperty(nameof(KafkaRequest.ApiKey))!.SetValue(request, api);
        typeof(KafkaRequest).GetProperty(nameof(KafkaRequest.ClientId))!.SetValue(request, Client);

        var written = request.Serialize();

        Assert.Equal((short)api, BinaryPrimitives.ReadInt16BigEndian(written));
        Assert.Equal(Client.Length, BinaryPrimitives.ReadInt16BigEndian(written.AsSpan(8)));
        Assert.Equal(Client, Encoding.UTF8.GetString(written, 10, Client.Length));
    }
}
