using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests;

/// <summary>
/// A request in a version the broker does not advertise for its API is refused before its body is read (#322).
/// </summary>
/// <remarks>
/// Every API but ApiVersions was parsed whatever its version: a request above the advertised maximum was read with
/// the newest layout the broker knows, which for a version with new fields reads them as something else — or reads
/// nothing wrong and answers in a version the broker never offered. Kafka's broker refuses such a request before it
/// reads the body and closes the connection (RequestContext.parseRequest, KAFKA-21160).
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class AdvertisedVersionsGateTests
{
    private readonly KafkaProtocolHandler _handler = new();

    public static TheoryData<ApiKey, short> VersionsJustOutside()
    {
        var data = new TheoryData<ApiKey, short>();
        foreach (var range in ProtocolVersions.Advertised.Concat(ProtocolVersions.Unadvertised).Where(r => r.ApiKey != ApiKey.ApiVersions))
        {
            data.Add(range.ApiKey, (short)(range.Max + 1));
            if (range.Min > 0)
                data.Add(range.ApiKey, (short)(range.Min - 1));
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(VersionsJustOutside))]
    public void ARequestJustOutsideTheVersionsTakenIsRefusedUnread(ApiKey apiKey, short version)
    {
        // No body at all: a parser that got as far as the body fails for another reason, or does not fail.
        var refused = Assert.Throws<UnsupportedApiVersionException>(() => _handler.ParseRequest(Header(apiKey, version)));

        Assert.Equal(apiKey, refused.ApiKey);
        Assert.Equal(version, refused.ApiVersion);
    }

    [Fact]
    public void WhatApiVersionsAnswersIsTheTableRequestsAreHeldAgainst()
    {
        var answered = ApiVersionsResponse.CreateDefault(correlationId: 1, apiVersion: 3).ApiVersions
            .Select(v => new ApiVersionRange((ApiKey)v.ApiKey, v.MinVersion, v.MaxVersion));

        Assert.Equal(ProtocolVersions.Advertised, answered);
        Assert.Equal(ProtocolVersions.Advertised.Count, ProtocolVersions.Advertised.Select(r => r.ApiKey).Distinct().Count());
        Assert.All(ProtocolVersions.Advertised, range =>
        {
            Assert.False(ProtocolVersions.IsOutsideAdvertised(range.ApiKey, range.Min));
            Assert.False(ProtocolVersions.IsOutsideAdvertised(range.ApiKey, range.Max));
        });
    }

    [Fact]
    public void AnApiVersionsRequestTheBrokerDoesNotKnowIsStillRead()
    {
        // The one request answered whatever its version, in version 0, so a newer client learns what the broker
        // takes (#319).
        var request = _handler.ParseRequest(Header(ApiKey.ApiVersions, (short)(ApiVersionsRequest.MaxSupportedVersion + 1)));

        Assert.IsType<ApiVersionsRequest>(request);
    }

    [Fact]
    public void AnApiTheBrokerDoesNotAdvertiseIsNotHeldAgainstTheTable()
    {
        Assert.False(ProtocolVersions.TryGetAdvertised(ApiKey.LeaderAndIsr, out _));
        Assert.False(ProtocolVersions.IsOutsideAdvertised(ApiKey.LeaderAndIsr, short.MaxValue));
        Assert.False(ProtocolVersions.IsOutsideAdvertised((ApiKey)(-1), 0));
        Assert.False(ProtocolVersions.IsOutsideAdvertised((ApiKey)short.MaxValue, 0));
    }

    /// <summary>
    /// Every API key Kafka has is either taken in a range of versions or not taken at all (#327): the APIs the broker
    /// answered without advertising them were read whatever their version.
    /// </summary>
    [Fact]
    public void EveryApiIsTakenInARangeOfVersionsOrNotAtAll()
    {
        Assert.Empty(ProtocolVersions.Advertised.Select(r => r.ApiKey).Intersect(ProtocolVersions.Unadvertised.Select(r => r.ApiKey)));

        foreach (var apiKey in Enum.GetValues<ApiKey>())
        {
            var request = Header(apiKey, version: 0);
            if (ProtocolVersions.TryGetTaken(apiKey, out _))
            {
                var failure = Record.Exception(() => _handler.ParseRequest(request));
                Assert.False(failure is NotSupportedException, $"{apiKey} has a range and no reader");
            }
            else
            {
                Assert.Throws<NotSupportedException>(() => _handler.ParseRequest(request));
            }
        }
    }

    // The four fields every header version has, with client id "c".
    private static byte[] Header(ApiKey apiKey, short version)
    {
        var header = new byte[2 + 2 + 4 + 2 + 1];
        BinaryPrimitives.WriteInt16BigEndian(header, (short)apiKey);
        BinaryPrimitives.WriteInt16BigEndian(header.AsSpan(2), version);
        BinaryPrimitives.WriteInt32BigEndian(header.AsSpan(4), 7);
        BinaryPrimitives.WriteInt16BigEndian(header.AsSpan(8), 1);
        header[10] = (byte)'c';
        return header;
    }
}
