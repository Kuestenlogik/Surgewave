using System.Net;
using System.Text;
using Kuestenlogik.Surgewave.Broker.EmbeddedConnect;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.EmbeddedConnect;

/// <summary>
/// A request of the Connect API to a broker that does not run the worker is answered by the one that does, as if it had
/// been asked itself (#282).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ConnectForwardingTests
{
    [Theory]
    [InlineData("/v3/connectors", true)]
    [InlineData("/v3/connectors/orders/tasks/0/restart", true)]
    [InlineData("/v3/clusters/local/connectors", true)]
    [InlineData("/v3/clusters/local/connector-plugins", true)]
    [InlineData("/v3/connector-plugins", true)]
    [InlineData("/api/pipelines", true)]
    [InlineData("/api/pipelines/7/chat/stream", true)]
    [InlineData("/api/plugins/orders/restart-pipelines", true)]
    [InlineData("/klsurgewave.ConnectService/ListConnectors", true)]
    [InlineData("/v3/clusters", false)]
    [InlineData("/v3/clusters/connectors", false)]
    [InlineData("/v3/clusters/local/topics/connectors", false)]
    [InlineData("/v3/topics", false)]
    [InlineData("/api/connectors", false)]
    [InlineData("/api/plugins", false)]
    [InlineData("/api/plugins/orders", false)]
    [InlineData("/klsurgewave.TopicService/ListTopics", false)]
    [InlineData("/health/live", false)]
    public void OnlyWhatTheWorkerAnswersIsPassedOn(string path, bool expected) =>
        Assert.Equal(expected, ConnectForwarding.IsAnsweredByTheWorker(path));

    [Fact]
    public async Task ARequestArrivesAsItWasSentAndSoDoesItsAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var worker = await StartAsync(HttpProtocols.Http1, async context =>
        {
            var request = context.Request;
            using var reader = new StreamReader(request.Body);
            var body = await reader.ReadToEndAsync(ct);
            context.Response.StatusCode = StatusCodes.Status409Conflict;
            context.Response.Headers["X-Answered-By"] = "worker";
            await context.Response.WriteAsync(
                $"{request.Method} {request.Path}{request.QueryString} {request.Headers.Authorization} {request.ContentType} {body}", ct);
        });
        await using var broker = await StartAsync(HttpProtocols.Http1, Forwarding(new ConnectForwarding.Target(2, AddressOf(worker))));
        using var http = new HttpClient();

        using var request = new HttpRequestMessage(HttpMethod.Put, new Uri(AddressOf(broker), "/v3/connectors/my%20orders%2Fnew/config?force=a%26b"))
        {
            Content = new StringContent("{}", Encoding.UTF8, "application/json"),
        };
        request.Headers.Authorization = new("Bearer", "token");
        using var response = await http.SendAsync(request, ct);

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("worker", Assert.Single(response.Headers.GetValues("X-Answered-By")));
        Assert.Equal("PUT /v3/connectors/my%20orders%2Fnew/config?force=a%26b Bearer token application/json; charset=utf-8 {}",
            await response.Content.ReadAsStringAsync(ct));
    }

    [Fact]
    public async Task AStreamArrivesWhileItIsWritten()
    {
        var ct = TestContext.Current.CancellationToken;
        var goOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartAsync(HttpProtocols.Http1, async context =>
        {
            context.Response.ContentType = "text/event-stream";
            await context.Response.WriteAsync("first\n", ct);
            await context.Response.Body.FlushAsync(ct);
            await goOn.Task.WaitAsync(ct);
            await context.Response.WriteAsync("second\n", ct);
        });
        await using var broker = await StartAsync(HttpProtocols.Http1, Forwarding(new ConnectForwarding.Target(2, AddressOf(worker))));
        using var http = new HttpClient();

        using var response = await http.GetAsync(
            new Uri(AddressOf(broker), "/api/pipelines/7/chat/stream"), HttpCompletionOption.ResponseHeadersRead, ct);
        using var reader = new StreamReader(await response.Content.ReadAsStreamAsync(ct));
        Assert.Equal("first", await reader.ReadLineAsync(ct));
        goOn.SetResult();
        Assert.Equal("second", await reader.ReadLineAsync(ct));
        Assert.Equal("text/event-stream", response.Content.Headers.ContentType?.MediaType);
    }

    [Fact]
    public async Task AGrpcCallComesBackWithItsStatus()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var worker = await StartAsync(HttpProtocols.Http2, async context =>
        {
            Assert.Equal("trailers", context.Request.Headers.TE);
            context.Response.ContentType = "application/grpc";
            context.Response.AppendTrailer("grpc-status", "5");
            await context.Request.Body.CopyToAsync(context.Response.Body, ct);
        });
        await using var broker = await StartAsync(HttpProtocols.Http2, Forwarding(new ConnectForwarding.Target(2, AddressOf(worker))));
        using var http = new HttpClient();

        byte[] message = [0, 0, 0, 0, 1, 42];
        using var request = new HttpRequestMessage(HttpMethod.Post, new Uri(AddressOf(broker), "/klsurgewave.ConnectService/GetConnector"))
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(message) { Headers = { ContentType = new("application/grpc") } },
        };
        request.Headers.TE.ParseAdd("trailers");
        using var response = await http.SendAsync(request, ct);

        Assert.Equal(message, await response.Content.ReadAsByteArrayAsync(ct));
        Assert.Equal("5", Assert.Single(response.TrailingHeaders.GetValues("grpc-status")));
    }

    [Fact]
    public async Task WithoutAnAnswerFromTheOtherBrokerItIs503()
    {
        var ct = TestContext.Current.CancellationToken;
        using var http = new HttpClient();
        var port = TestPorts.Reserve();
        var nobodyListens = new UriBuilder(Uri.UriSchemeHttp, "127.0.0.1", port).Uri;

        foreach (var target in new ConnectForwarding.Target[] { new(null, null), new(2, null), new(2, nobodyListens) })
        {
            await using var broker = await StartAsync(HttpProtocols.Http1, Forwarding(target));
            using var response = await http.GetAsync(new Uri(AddressOf(broker), "/v3/connectors"), ct);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        }
    }

    [Fact]
    public async Task ThisBrokerAnswersWhatIsItsOwnAndWhatWasPassedOnToIt()
    {
        var ct = TestContext.Current.CancellationToken;
        using var http = new HttpClient();
        await using var seated = await StartAsync(HttpProtocols.Http1, Forwarding(null));
        // Believes in another broker, which believes in this one.
        await using var unsure = await StartAsync(HttpProtocols.Http1, Forwarding(new ConnectForwarding.Target(2, null)));

        Assert.Equal("own", await http.GetStringAsync(new Uri(AddressOf(seated), "/v3/connectors"), ct));
        Assert.Equal("own", await http.GetStringAsync(new Uri(AddressOf(unsure), "/v3/topics"), ct));
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(AddressOf(unsure), "/v3/connectors"));
        request.Headers.Add(ConnectForwarding.ForwardedHeader, "1");
        using var response = await http.SendAsync(request, ct);
        Assert.Equal("own", await response.Content.ReadAsStringAsync(ct));
    }

    private static RequestDelegate Forwarding(ConnectForwarding.Target? target)
    {
        var client = PeerHttpEndpoints.CreateClient(new BrokerConfig(), new ConfigurationBuilder().Build());
        var forwarding = new ConnectForwarding(client, _ => target, NullLogger.Instance);
        return context => forwarding.InvokeAsync(context, own => own.Response.WriteAsync("own"));
    }

    private static async Task<WebApplication> StartAsync(HttpProtocols protocols, RequestDelegate answer)
    {
        var builder = WebApplication.CreateSlimBuilder();
        // The broker's appsettings.json lies beside the tests and names endpoints of its own.
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = protocols));
        var app = builder.Build();
        app.Run(answer);
        await app.StartAsync(TestContext.Current.CancellationToken);
        return app;
    }

    private static Uri AddressOf(WebApplication app) => new(app.Urls.Single());
}
