using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>
/// The calls that take a stream from the client over a WebSocket (#352): what the client sends reaches the call in
/// its order, what the call answers the client, and the end of either is told to the other. The services are fakes, so
/// that what they were asked and how they ended is seen.
/// </summary>
public sealed class GrpcOverWebSocketTests : IAsyncLifetime
{
    private const string Batch = "/v3/streams/producer/produce-batch";
    private const string Stream = "/v3/streams/producer/produce-stream";
    private const string Consume = "/v3/streams/consumer/consume-stream";

    private readonly WebApplication _app;
    private readonly Seen _seen = new();

    public GrpcOverWebSocketTests()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddGrpc();
        builder.Services.AddInnerGrpcCalls();
        builder.Services.AddSingleton(_seen);
        _app = builder.Build();
        _app.Urls.Add("http://127.0.0.1:0");
        // A gate of the host, as authentication is one.
        _app.Use(async (context, next) =>
        {
            if (context.Request.Path.StartsWithSegments("/klsurgewave.ProducerService") && context.Request.Headers.ContainsKey("X-Refuse"))
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                await context.Response.WriteAsync("Not for you.");
                return;
            }
            await next();
        });
        _app.UseWebSocketsOf(["https://dashboard.example.com"]);
        _app.MapGrpcService<FakeProducer>();
        _app.MapGrpcService<FakeConsumer>();
        _app.MapGrpcOverWebSocket();
        _app.Map("/ws/plugin", async context => { using var _ = await context.WebSockets.AcceptWebSocketAsync(); });
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await _app.StartAsync(Ct);

    public ValueTask DisposeAsync() => _app.DisposeAsync();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABatchIsAnsweredOnceTheClientHasSentIt(bool withACloseFrame)
    {
        using var socket = await OpenAsync(Batch);
        foreach (var value in (string[])["a", "b", "c"])
            await SendAsync(socket, $$$"""{"topic":"orders","record":{"value":"{{{Base64(value)}}}"}}""");
        // A browser hands out nothing any more once it has closed, so it says the end with an empty message.
        if (withACloseFrame)
            await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, Ct);
        else
            await SendAsync(socket, "");

        var answer = await ReceiveAsync(socket);
        Assert.Equal(3, answer?.GetProperty("totalRecords").GetInt32());
        Assert.Equal(["a", "b", "c"], answer?.GetProperty("responses").EnumerateArray().Select(r => r.GetProperty("topic").GetString()));
        Assert.Null(await ReceiveAsync(socket));
        Assert.Equal(WebSocketCloseStatus.NormalClosure, socket.CloseStatus);
    }

    [Fact]
    public async Task AConversationGoesToAndFro()
    {
        using var socket = await OpenAsync(Stream);
        for (var i = 0; i < 3; i++)
        {
            await SendAsync(socket, $$"""{"topic":"t{{i}}","partition":{{i}} }""");
            // Answered before the next one is sent.
            var answer = await ReceiveAsync(socket);
            Assert.Equal($"t{i}", answer?.GetProperty("topic").GetString());
            Assert.Equal("NONE", answer?.GetProperty("status").GetProperty("errorCode").GetString());
        }

        await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, Ct);
        Assert.Equal(WebSocketCloseStatus.NormalClosure, socket.CloseStatus);
        Assert.Equal("completed", await _seen.EndAsync(Ct));
    }

    [Fact]
    public async Task AMessageOfAnyLengthComesWhole()
    {
        // In parts of the WebSocket, and longer than what the pipe to the call holds.
        using var socket = await OpenAsync(Stream);
        var value = new string('v', 600_000);
        var message = Encoding.UTF8.GetBytes($$$"""{"topic":"long","record":{"value":"{{{Base64(value)}}}"}}""");
        foreach (var part in message.Chunk(70_000))
            await socket.SendAsync(part, WebSocketMessageType.Text, endOfMessage: false, Ct);
        await socket.SendAsync(ReadOnlyMemory<byte>.Empty, WebSocketMessageType.Text, endOfMessage: true, Ct);

        Assert.Equal("600000", (await ReceiveAsync(socket))?.GetProperty("offset").GetString());
    }

    [Theory]
    [InlineData("""{"topik":"orders"}""")]
    [InlineData("not json")]
    public async Task AMessageThatIsNoneEndsTheCallAndIsSaid(string message)
    {
        using var socket = await OpenAsync(Stream);
        await SendAsync(socket, message);

        Assert.Null(await ReceiveAsync(socket));
        Assert.Equal(4003, (int?)socket.CloseStatus);
        Assert.StartsWith("InvalidArgument: ", socket.CloseStatusDescription, StringComparison.Ordinal);
        Assert.Equal("cancelled", await _seen.EndAsync(Ct));
    }

    [Fact]
    public async Task HowTheCallFailedIsTheCodeOfTheClose()
    {
        using var socket = await OpenAsync(Stream);
        // Longer than a Close frame has room for, and cut within a character of several bytes if it were cut anywhere.
        await SendAsync(socket, """{"topic":"fail"}""");

        Assert.Null(await ReceiveAsync(socket));
        Assert.Equal(4000 + (int)StatusCode.ResourceExhausted, (int?)socket.CloseStatus);
        Assert.StartsWith("ResourceExhausted: \u20ac\u20ac\u20ac", socket.CloseStatusDescription, StringComparison.Ordinal);
        Assert.EndsWith("\u20ac", socket.CloseStatusDescription, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WhatAGateRefusesIsRefusedToTheStream()
    {
        using var socket = await OpenAsync(Batch, options => options.SetRequestHeader("X-Refuse", "1"));

        Assert.Null(await ReceiveAsync(socket));
        Assert.Equal(4000 + (int)StatusCode.PermissionDenied, (int?)socket.CloseStatus);
        Assert.Equal("PermissionDenied: Not for you.", socket.CloseStatusDescription);
    }

    [Fact]
    public async Task AConsumerThatClosesIsLetGoAtOnce()
    {
        using var socket = await OpenAsync(Consume);
        await SendAsync(socket, """{"type":"START","topic":"orders"}""");
        Assert.Equal("orders", (await ReceiveAsync(socket))?.GetProperty("topic").GetString());

        // The call would go on without end: it only reads, so there is nothing to wait for.
        await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, Ct).WaitAsync(TimeSpan.FromSeconds(20), Ct);
        Assert.Equal("cancelled", await _seen.EndAsync(Ct));
    }

    [Fact]
    public async Task AClientThatIsGoneEndsTheCall()
    {
        using (var socket = await OpenAsync(Consume))
        {
            await SendAsync(socket, """{"type":"START","topic":"orders"}""");
            await ReceiveAsync(socket);
            socket.Abort();
        }

        Assert.Equal("cancelled", await _seen.EndAsync(Ct));
    }

    [Fact]
    public async Task ABrokerThatStopsSaysSo()
    {
        using var socket = await OpenAsync(Consume);
        await SendAsync(socket, """{"type":"START","topic":"orders"}""");
        await ReceiveAsync(socket);

        var stopping = _app.StopAsync(Ct);
        while (await ReceiveAsync(socket) is not null)
        {
        }
        Assert.Equal(WebSocketCloseStatus.EndpointUnavailable, socket.CloseStatus);
        await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, Ct);
        await stopping.WaitAsync(TimeSpan.FromSeconds(20), Ct);
    }

    [Theory]
    [InlineData(Batch, null, HttpStatusCode.SwitchingProtocols)]
    [InlineData(Batch, "https://dashboard.example.com", HttpStatusCode.SwitchingProtocols)]
    [InlineData(Batch, "self", HttpStatusCode.SwitchingProtocols)]
    [InlineData(Batch, "https://evil.example.com", HttpStatusCode.Forbidden)]
    [InlineData(Batch, "null", HttpStatusCode.Forbidden)]
    [InlineData("/ws/plugin", null, HttpStatusCode.SwitchingProtocols)]
    [InlineData("/ws/plugin", "https://dashboard.example.com", HttpStatusCode.SwitchingProtocols)]
    [InlineData("/ws/plugin", "https://evil.example.com", HttpStatusCode.Forbidden)]
    public async Task APageOfAnotherOriginIsRefused(string path, string? origin, HttpStatusCode expected)
    {
        using var socket = new ClientWebSocket();
        socket.Options.CollectHttpResponseDetails = true;
        if (origin is not null)
            socket.Options.SetRequestHeader("Origin", origin == "self" ? _app.Urls.Single() : origin);

        try
        {
            await socket.ConnectAsync(Address(path), Ct);
        }
        catch (WebSocketException) when (expected != HttpStatusCode.SwitchingProtocols)
        {
            // What it was answered is below.
        }

        Assert.Equal(expected, socket.HttpStatusCode);
    }

    [Fact]
    public async Task ARequestThatIsNoWebSocketIsToldToBeOne()
    {
        using var http = new HttpClient { BaseAddress = new Uri(_app.Urls.Single()) };
        using var answer = await http.GetAsync(new Uri(Batch, UriKind.Relative), Ct);

        Assert.Equal(HttpStatusCode.UpgradeRequired, answer.StatusCode);
        Assert.Contains("ProducerService.ProduceBatch", await answer.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
    }

    private Uri Address(string path) => new(_app.Urls.Single().Replace("http://", "ws://", StringComparison.Ordinal) + path);

    private async Task<ClientWebSocket> OpenAsync(string path, Action<ClientWebSocketOptions>? configure = null)
    {
        var socket = new ClientWebSocket();
        configure?.Invoke(socket.Options);
        await socket.ConnectAsync(Address(path), Ct);
        return socket;
    }

    private static Task SendAsync(ClientWebSocket socket, string message) =>
        socket.SendAsync(Encoding.UTF8.GetBytes(message), WebSocketMessageType.Text, endOfMessage: true, Ct);

    // Null for the Close frame.
    private static async Task<JsonElement?> ReceiveAsync(ClientWebSocket socket)
    {
        using var message = new MemoryStream();
        var buffer = new byte[4096];
        while (true)
        {
            var received = await socket.ReceiveAsync(buffer, Ct).WaitAsync(TimeSpan.FromSeconds(60), Ct);
            if (received.MessageType == WebSocketMessageType.Close)
                return null;
            message.Write(buffer, 0, received.Count);
            if (!received.EndOfMessage)
                continue;
            using var json = JsonDocument.Parse(message.ToArray());
            return json.RootElement.Clone();
        }
    }

    private static string Base64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    // How the last call ended.
    private sealed class Seen
    {
        private readonly TaskCompletionSource<string> _end = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void End(string how) => _end.TrySetResult(how);

        public Task<string> EndAsync(CancellationToken ct) => _end.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
    }

    private sealed class FakeProducer(Seen seen) : ProducerService.ProducerServiceBase
    {
        public override async Task<ProduceBatchResponse> ProduceBatch(
            IAsyncStreamReader<ProduceRequest> requestStream, ServerCallContext context)
        {
            var answer = new ProduceBatchResponse();
            await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
            {
                answer.TotalRecords++;
                answer.Responses.Add(new ProduceResponse { Topic = request.Record.Value.ToStringUtf8() });
            }
            return answer;
        }

        public override async Task ProduceStream(
            IAsyncStreamReader<ProduceRequest> requestStream, IServerStreamWriter<ProduceResponse> responseStream,
            ServerCallContext context)
        {
            try
            {
                await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
                {
                    if (request.Topic == "fail")
                        throw new RpcException(new Status(StatusCode.ResourceExhausted, new string('\u20ac', 100)));
                    await responseStream.WriteAsync(new ProduceResponse
                    {
                        Topic = request.Topic,
                        Offset = request.Record?.Value.Length ?? 0,
                        Status = new ResponseStatus(),
                    });
                }
                seen.End("completed");
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException)
            {
                seen.End("cancelled");
            }
        }
    }

    private sealed class FakeConsumer(Seen seen) : ConsumerService.ConsumerServiceBase
    {
        public override async Task ConsumeStream(
            IAsyncStreamReader<ConsumeStreamControl> requestStream, IServerStreamWriter<ConsumeResponse> responseStream,
            ServerCallContext context)
        {
            await requestStream.MoveNext(context.CancellationToken);
            try
            {
                while (true)
                {
                    await responseStream.WriteAsync(new ConsumeResponse { Topic = requestStream.Current.Topic }, context.CancellationToken);
                    await Task.Delay(20, context.CancellationToken);
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException)
            {
                seen.End("cancelled");
            }
        }
    }
}
