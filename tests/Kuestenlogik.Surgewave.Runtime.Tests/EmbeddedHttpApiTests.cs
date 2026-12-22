using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Grpc.Net.Client;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>The gRPC and REST API of the broker application, on a broker in the process of its host (#206).</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class EmbeddedHttpApiTests
{
    private static readonly HttpClient Http = new();

    [Fact(Timeout = 60_000)]
    public async Task WithoutTheCall_TheBrokerServesNeither()
    {
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage()
            .Build().StartAsync(TestContext.Current.CancellationToken);

        Assert.Null(broker.RestAddress);
        Assert.Null(broker.GrpcAddress);
        Assert.False(broker.IsClusterEnabled);
    }

    [Fact(Timeout = 120_000)]
    public async Task WhatGrpcCreates_RestShows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithBrokerId(4).WithMemoryStorage().WithHttpApi()
            .Build().StartAsync(ct);
        using var channel = GrpcChannel.ForAddress(broker.GrpcAddress!);

        await new TopicService.TopicServiceClient(channel).CreateTopicAsync(
            new CreateTopicRequest { Topic = "orders", NumPartitions = 2, ReplicationFactor = 1 }, cancellationToken: ct);
        using var produced = await Http.PostAsJsonAsync(
            new Uri(broker.RestAddress!, "/admin/messages/orders"), new { key = "k", value = "hello", partition = 1 }, ct);

        Assert.True(produced.IsSuccessStatusCode, await produced.Content.ReadAsStringAsync(ct));
        Assert.Equal(1, broker.LogManager.GetLog(new() { Topic = "orders", Partition = 1 })!.HighWatermark);
        var messages = await Http.GetStringAsync(new Uri(broker.RestAddress!, "/admin/messages/orders/1"), ct);
        Assert.Contains("hello", messages, StringComparison.Ordinal);
        // JSON transcoding: the gRPC services over REST.
        Assert.Contains("orders", await Http.GetStringAsync(new Uri(broker.RestAddress!, "/v3/topics"), ct), StringComparison.Ordinal);

        Assert.Equal("Healthy", await Http.GetStringAsync(new Uri(broker.RestAddress!, "/health/ready"), ct));
        var info = await new AdminService.AdminServiceClient(channel).GetBrokerInfoAsync(new GetBrokerInfoRequest(), cancellationToken: ct);
        Assert.Equal((4, broker.RestAddress!.Port), (info.BrokerId, info.GrpcPort));
    }

    [Fact(Timeout = 120_000)]
    public async Task TwoBrokersInOneProcess_EachServeTheirOwn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var first = await SurgewaveRuntime.CreateBuilder().WithBrokerId(1).WithMemoryStorage().WithHttpApi().Build().StartAsync(ct);
        await using var second = await SurgewaveRuntime.CreateBuilder().WithBrokerId(2).WithMemoryStorage().WithHttpApi().Build().StartAsync(ct);
        using var toFirst = GrpcChannel.ForAddress(first.GrpcAddress!);
        using var toSecond = GrpcChannel.ForAddress(second.GrpcAddress!);

        await new TopicService.TopicServiceClient(toFirst).CreateTopicAsync(
            new CreateTopicRequest { Topic = "of-the-first", NumPartitions = 1, ReplicationFactor = 1 }, cancellationToken: ct);

        var ofFirst = await new TopicService.TopicServiceClient(toFirst).ListTopicsAsync(new ListTopicsRequest(), cancellationToken: ct);
        var ofSecond = await new TopicService.TopicServiceClient(toSecond).ListTopicsAsync(new ListTopicsRequest(), cancellationToken: ct);
        Assert.Contains("of-the-first", ofFirst.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("of-the-first", ofSecond.ToString(), StringComparison.Ordinal);
        Assert.Contains("\"broker_id\":2", await Http.GetStringAsync(new Uri(second.RestAddress!, "/health"), ct), StringComparison.Ordinal);
    }

    [Fact(Timeout = 120_000)]
    public async Task ADisposedBroker_FreesItsPorts()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage().WithHttpApi().Build().StartAsync(ct);
        var (rest, grpc) = (broker.RestAddress!.Port, broker.GrpcAddress!.Port);

        await broker.DisposeAsync();

        foreach (var port in new[] { rest, grpc })
        {
            using var listener = new TcpListener(IPAddress.Loopback, port);
            listener.Start();
        }
    }

    [Fact(Timeout = 120_000)]
    public async Task APortThatIsTaken_FailsTheStart()
    {
        var ct = TestContext.Current.CancellationToken;
        using var taken = new TcpListener(IPAddress.Loopback, 0);
        taken.Start();
        var port = ((IPEndPoint)taken.LocalEndpoint).Port;

        await Assert.ThrowsAsync<IOException>(() => SurgewaveRuntime.CreateBuilder().WithMemoryStorage()
            .WithHttpApi(api => api.Port = port).Build().StartAsync(ct));
    }

    [Fact(Timeout = 120_000)]
    public async Task WithACertificate_OneEndpointServesBothOverTls()
    {
        var ct = TestContext.Current.CancellationToken;
        using var certificate = SelfSigned();
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage()
            .WithHttpApi(api => api.Certificate = certificate).Build().StartAsync(ct);

        Assert.Equal(Uri.UriSchemeHttps, broker.RestAddress!.Scheme);
        Assert.Equal(broker.RestAddress, broker.GrpcAddress);
        using var http = new HttpClient(Trusting(certificate));
        Assert.Equal("Healthy", await StatusOf(http, broker.RestAddress, ct));
        using var channel = GrpcChannel.ForAddress(broker.GrpcAddress!, new GrpcChannelOptions { HttpHandler = Trusting(certificate), DisposeHttpClient = true });
        await new ClusterService.ClusterServiceClient(channel).PingAsync(new PingRequest(), cancellationToken: ct);
    }

    [Fact(Timeout = 120_000)]
    public async Task ThePortAndTheCertificate_AreThoseOfTheSection()
    {
        var ct = TestContext.Current.CancellationToken;
        var directory = Directory.CreateTempSubdirectory("surgewave-embedded-tls-");
        try
        {
            using var certificate = SelfSigned();
            var (path, keyPath) = (Path.Combine(directory.FullName, "tls.crt"), Path.Combine(directory.FullName, "tls.key"));
            await File.WriteAllTextAsync(path, certificate.ExportCertificatePem(), ct);
            using (var key = certificate.GetECDsaPrivateKey()!)
                await File.WriteAllTextAsync(keyPath, key.ExportPkcs8PrivateKeyPem(), ct);
            var port = TestPorts.Reserve();
            var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["GrpcPort"] = $"{port}",
                ["GrpcUseTls"] = "true",
                ["GrpcCertificatePath"] = path,
                ["GrpcCertificateKeyPath"] = keyPath,
            }).Build();
            await using var broker = await SurgewaveRuntime.CreateBuilder().WithConfiguration(section).WithMemoryStorage().WithHttpApi()
                .Build().StartAsync(ct);

            Assert.Equal((Uri.UriSchemeHttps, port), (broker.RestAddress!.Scheme, broker.RestAddress.Port));
            using var http = new HttpClient(Trusting(certificate));
            Assert.Equal("Healthy", await StatusOf(http, broker.RestAddress, ct));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact(Timeout = 120_000)]
    public async Task WhereTheSectionAsksForAToken_ARequestWithoutOneIsRefused_AndTheProbesAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Security:RestApiAuth:Enabled"] = "true",
            ["Security:RestApiAuth:Issuer"] = "https://issuer.invalid",
            ["Security:RestApiAuth:Audience"] = "surgewave",
        }).Build();
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithConfiguration(section).WithMemoryStorage().WithHttpApi()
            .Build().StartAsync(ct);

        using var refused = await Http.GetAsync(new Uri(broker.RestAddress!, "/admin/quotas"), ct);
        Assert.Equal(HttpStatusCode.Unauthorized, refused.StatusCode);
        using var channel = GrpcChannel.ForAddress(broker.GrpcAddress!);
        var call = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
            await new TopicService.TopicServiceClient(channel).ListTopicsAsync(new ListTopicsRequest(), cancellationToken: ct));
        Assert.Equal(Grpc.Core.StatusCode.Unauthenticated, call.StatusCode);
        Assert.Equal("Healthy", await StatusOf(Http, broker.RestAddress!, ct));
    }

    private static async Task<string?> StatusOf(HttpClient http, Uri address, CancellationToken ct) =>
        (await http.GetFromJsonAsync<JsonElement>(new Uri(address, "/health"), ct)).GetProperty("status").GetString();

    private static SocketsHttpHandler Trusting(X509Certificate2 certificate)
    {
        var handler = new SocketsHttpHandler();
        handler.SslOptions.RemoteCertificateValidationCallback = (_, presented, _, _) =>
            presented is not null && presented.GetCertHashString() == certificate.GetCertHashString();
        return handler;
    }

    private static X509Certificate2 SelfSigned()
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        // Schannel takes no ephemeral key, so the certificate goes through a PKCS#12.
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), password: null);
    }
}
