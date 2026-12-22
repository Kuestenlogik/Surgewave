using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Broker.EmbeddedConnect;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;
using BrokerEndpoints = Kuestenlogik.Surgewave.Broker.Hosting.BrokerEndpoints;

namespace Kuestenlogik.Surgewave.Broker.Tests.EmbeddedConnect;

/// <summary>
/// Brokers find each other's HTTP endpoints by what each registers in the cluster, and trust the certificates the
/// cluster uses (#282).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class PeerHttpEndpointsTests
{
    [Theory]
    [InlineData("false", "http://broker-1:9093/", "http://broker-1:9094/")]
    [InlineData("true", "https://broker-1:9093/", "https://broker-1:9093/")]
    public void WhatABrokerRegistersIsWhereTheOthersFindIt(string tls, string rest, string grpc)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            [BrokerEndpoints.UseTlsKey] = tls,
            [BrokerEndpoints.GrpcUrlKey] = "http://127.0.0.1:9093",
            [BrokerEndpoints.SecondUrlKey] = "http://127.0.0.1:9094",
            ["Kestrel:Endpoints:GrpcHttp3:Protocols"] = "Http1AndHttp2AndHttp3",
        }).Build();
        BrokerEndpoints.Apply(configuration);

        var broker = Broker(PeerHttpEndpoints.Advertised(new BrokerConfig { Host = "broker-1" }, configuration));

        Assert.Equal(new Uri(rest), PeerHttpEndpoints.Of(broker, grpc: false));
        Assert.Equal(new Uri(grpc), PeerHttpEndpoints.Of(broker, grpc: true));
    }

    [Fact]
    public void ABrokerThatRegisteredNoneIsNotGuessedAt()
    {
        Assert.Null(PeerHttpEndpoints.Of(Broker([]), grpc: false));
        Assert.Null(PeerHttpEndpoints.Of(Broker([]), grpc: true));
    }

    [Theory]
    [InlineData(BrokerConfig.HttpListenerName)]
    [InlineData(BrokerConfig.GrpcListenerName)]
    public void NoClientListenerTakesTheirNames(string name)
    {
        var config = new BrokerConfig { Listeners = [new ClientListener { Name = name, Port = 9192, AdvertisedHost = "external" }] };

        Assert.Contains(config.Validate(), e => e.Contains($"'{name}' is taken", StringComparison.Ordinal));
    }

    [Fact]
    public void TheBrokersOwnCertificateAndTheClusterCasAreTrustedAndNoOther()
    {
        using var ca = SelfSigned("CN=cluster-ca", isCa: true);
        using var key = RSA.Create(2048);
        var asked = new CertificateRequest("CN=broker-2", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        using var ofTheCluster = asked.Create(ca, DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddDays(1), [1, 2, 3, 4]);
        using var own = SelfSigned("CN=shared", isCa: false);
        using var foreign = SelfSigned("CN=broker-2", isCa: false);
        const SslPolicyErrors untrusted = SslPolicyErrors.RemoteCertificateChainErrors;
        const SslPolicyErrors otherName = untrusted | SslPolicyErrors.RemoteCertificateNameMismatch;

        Assert.True(PeerHttpEndpoints.IsTrusted(foreign, null, SslPolicyErrors.None, own, ca));
        Assert.True(PeerHttpEndpoints.IsTrusted(own, null, otherName, own, ca));
        Assert.True(PeerHttpEndpoints.IsTrusted(ofTheCluster, null, untrusted, own, ca));
        Assert.False(PeerHttpEndpoints.IsTrusted(ofTheCluster, null, otherName, own, ca));
        Assert.False(PeerHttpEndpoints.IsTrusted(ofTheCluster, null, untrusted, own, null));
        Assert.False(PeerHttpEndpoints.IsTrusted(foreign, null, untrusted, own, ca));
        Assert.False(PeerHttpEndpoints.IsTrusted(null, null, SslPolicyErrors.RemoteCertificateNotAvailable, own, ca));
    }

    private static BrokerNode Broker(IReadOnlyList<ListenerSpec> listeners) =>
        new() { BrokerId = 2, Host = "broker-1", Port = 9092, Listeners = listeners };

    private static X509Certificate2 SelfSigned(string name, bool isCa)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest(name, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(isCa, false, 0, true));
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-10), DateTimeOffset.UtcNow.AddDays(2));
    }
}
