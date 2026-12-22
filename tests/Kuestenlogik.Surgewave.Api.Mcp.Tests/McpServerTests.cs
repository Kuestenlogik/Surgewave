using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Mcp.Tests;

/// <summary>
/// The MCP server over HTTP with the client of the SDK (#355): a tool is answered by the gRPC call behind it, through
/// the pipeline of the host and with the credentials of the caller; a long answer comes in pages, a stream in the
/// part that was waited for. The services are fakes, so that what they were asked is seen.
/// </summary>
public sealed class McpServerTests : IAsyncLifetime
{
    private readonly WebApplication _app;
    private readonly List<string> _passed = [];
    private McpClient _client = null!;

    public McpServerTests()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddGrpc();
        builder.Services.AddSurgewaveMcp();
        builder.Services.AddScoped<OfTheCall>();
        _app = builder.Build();
        _app.Urls.Add("http://127.0.0.1:0");

        // A gate of the host, as authentication is one.
        _app.Use(async (context, next) =>
        {
            lock (_passed)
                _passed.Add(context.Request.Path.Value ?? "");
            if (context.Request.Headers["X-Refuse"] == context.Request.Path.Value)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                await context.Response.WriteAsync("Not for you.");
                return;
            }
            await next();
        });
        _app.MapGrpcService<FakeCluster>();
        _app.MapGrpcService<FakeTopics>();
        _app.MapGrpcService<FakeProducer>();
        _app.MapSurgewaveMcp(new McpConfig { AllowedOrigins = ["https://agent.example.com"] });
    }

    public async ValueTask InitializeAsync()
    {
        await _app.StartAsync(TestContext.Current.CancellationToken);
        _client = await ConnectAsync([]);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _app.DisposeAsync();
    }

    [Fact]
    public async Task TheClientSeesTheTools()
    {
        var tools = await _client.ListToolsAsync(cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal("surgewave", _client.ServerInfo?.Name);
        Assert.Equal(McpToolCatalog.Tools.Count, tools.Count);
        var quorum = Assert.Single(tools, tool => tool.Name == "cluster_describe_quorum");
        Assert.StartsWith("The quorum of the metadata log as its leader knows it", quorum.Description, StringComparison.Ordinal);
        Assert.EndsWith("(ClusterService.DescribeQuorum, GET /v3/quorum)", quorum.Description, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AToolIsAnsweredByItsCall()
    {
        var answer = await CallAsync("cluster_add_raft_voter", new()
        {
            ["nodeId"] = 4,
            ["listeners"] = new[] { new { name = "REPLICATION", host = "node-4", port = 9004 } },
            // The name of the proto file as well as the one of the JSON form.
            ["timeout_ms"] = 500,
        });

        Assert.NotEqual(true, answer.IsError);
        Assert.Equal("NONE", answer.StructuredContent!.Value.GetProperty("status").GetProperty("errorCode").GetString());
        Assert.Equal(4504, answer.StructuredContent.Value.GetProperty("leaderId").GetInt32());
        // For a client that knows no structured content.
        Assert.Equal(answer.StructuredContent.Value.GetRawText(), TextOf(answer));
    }

    [Fact]
    public async Task TheCallPassesTheGatesOfTheHostWithTheHeadersOfTheCaller()
    {
        await using var client = await ConnectAsync(new() { ["Authorization"] = "Bearer of-the-caller" });
        var answer = await client.CallToolAsync("cluster_get_cluster_info", cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal("Bearer of-the-caller from 127.0.0.1", answer.StructuredContent!.Value.GetProperty("clusterId").GetString());
        lock (_passed)
            Assert.Equal(["/mcp", "/klsurgewave.ClusterService/GetClusterInfo"], _passed.TakeLast(2));
    }

    [Fact]
    public async Task WhatAGateRefusesIsRefusedToTheTool()
    {
        await using var client = await ConnectAsync(new() { ["X-Refuse"] = "/klsurgewave.TopicService/DeleteTopic" });
        var answer = await client.CallToolAsync("topic_delete_topic", new Dictionary<string, object?> { ["topic"] = "orders" },
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(answer.IsError);
        Assert.Equal("PermissionDenied: Not for you.", TextOf(answer));
    }

    [Fact]
    public async Task WhatTheCallAnswersAsAnErrorIsOneForTheTool()
    {
        // Said in the answer, as most calls do.
        var refused = await CallAsync("topic_delete_topic", new() { ["topic"] = "missing" });
        Assert.True(refused.IsError);
        Assert.Equal("UNKNOWN_TOPIC_OR_PARTITION",
            refused.StructuredContent!.Value.GetProperty("status").GetProperty("errorCode").GetString());

        // Said by the status of the call, with what gRPC writes in escapes.
        var failed = await CallAsync("topic_create_topic", new() { ["topic"] = "a" });
        Assert.True(failed.IsError);
        Assert.Equal("FailedPrecondition: 100 % full\nand closed", TextOf(failed));

        // Thrown by it.
        var broken = await CallAsync("cluster_ping", []);
        Assert.True(broken.IsError);
        Assert.StartsWith("Unknown: ", TextOf(broken), StringComparison.Ordinal);

        // Not served by this host.
        var absent = await CallAsync("quota_list_client_quotas", []);
        Assert.True(absent.IsError);
        Assert.StartsWith("Unimplemented: ", TextOf(absent), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("topic_delete_topic", """{"topik":"orders"}""", "topik")]
    [InlineData("topic_delete_topic", """{"topic":{"name":"orders"}}""", "")]
    [InlineData("topic_list_topics", """{"pageSize":0}""", "\"pageSize\" is a whole number from 1 to 1000.")]
    [InlineData("topic_list_topics", """{"pageToken":"next"}""", "\"pageToken\" is the nextPageToken of an earlier answer.")]
    [InlineData("topic_describe_config", """{"waitMs":10}""", "waitMs")]
    [InlineData("producer_produce_batch", """{"topic":"orders"}""", "\"messages\"")]
    public async Task AnArgumentThatIsNoneIsRefused(string tool, string arguments, string reason)
    {
        var answer = await CallAsync(tool, JsonSerializer.Deserialize<Dictionary<string, object?>>(arguments)!);

        Assert.True(answer.IsError);
        Assert.StartsWith("InvalidArgument: ", TextOf(answer), StringComparison.Ordinal);
        Assert.Contains(reason, TextOf(answer), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AToolThatIsNoneIsAnErrorOfTheProtocol()
    {
        var error = await Assert.ThrowsAsync<McpProtocolException>(() => CallAsync("topic_eat_topic", []));

        Assert.Equal(McpErrorCode.InvalidParams, error.ErrorCode);
    }

    [Fact]
    public async Task ALongAnswerComesInPages()
    {
        var names = new List<string>();
        var sizes = new List<int>();
        string? token = null;
        do
        {
            var page = (await CallAsync("topic_list_topics", new() { ["page_size"] = 100, ["pageToken"] = token })).StructuredContent!.Value;
            var infos = page.GetProperty("topicInfos").EnumerateArray().Select(topic => topic.GetProperty("name").GetString()!).ToList();
            // Two lists that name the same things are cut at the same places.
            Assert.Equal(infos, page.GetProperty("topics").EnumerateArray().Select(topic => topic.GetString()!));
            names.AddRange(infos);
            sizes.Add(infos.Count);
            token = page.TryGetProperty(McpPaging.NextPageToken, out var next) ? next.GetString() : null;
        }
        while (token is not null);

        Assert.Equal([100, 100, 50], sizes);
        Assert.Equal(FakeTopics.Names, names);
    }

    [Fact]
    public async Task AStreamOfTheBrokerIsWaitedForAndLetGo()
    {
        var full = (await CallAsync("cluster_watch_health", new() { ["pageSize"] = 3, ["waitMs"] = 60_000 })).StructuredContent!.Value;
        Assert.Equal([1, 2, 3], full.GetProperty("messages").EnumerateArray().Select(message => message.GetProperty("brokerCount").GetInt32()));
        Assert.False(full.GetProperty("ended").GetBoolean());
        // The call is ended with it: nobody reads on.
        await FakeCluster.WatchEnded.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        // Less than was asked for, by the time that was given.
        var few = (await CallAsync("cluster_watch_health", new() { ["intervalSeconds"] = 3600, ["waitMs"] = 2000 })).StructuredContent!.Value;
        Assert.Equal(1, Assert.Single(few.GetProperty("messages").EnumerateArray()).GetProperty("brokerCount").GetInt32());
        Assert.False(few.GetProperty("ended").GetBoolean());

        // A stream the broker ends itself.
        var ended = (await CallAsync("cluster_watch_health", new() { ["intervalSeconds"] = -1 })).StructuredContent!.Value;
        Assert.Empty(ended.GetProperty("messages").EnumerateArray());
        Assert.True(ended.GetProperty("ended").GetBoolean());
    }

    [Fact]
    public async Task AStreamToTheBrokerIsAnArray()
    {
        // More than the pipe between the call and its reader holds, in both directions.
        var value = Convert.ToBase64String(new byte[1024]);
        var answer = await CallAsync("producer_produce_batch", new()
        {
            ["messages"] = Enumerable.Range(0, 3000).Select(i => new { topic = $"t{i}", record = new { value } }).ToArray(),
        });

        var content = answer.StructuredContent!.Value;
        Assert.Equal(3000, content.GetProperty("totalRecords").GetInt32());
        Assert.Equal("t2999", content.GetProperty("responses")[2999].GetProperty("topic").GetString());
        // 64-bit numbers as the REST API writes them.
        Assert.Equal("1024", content.GetProperty("responses")[0].GetProperty("offset").GetString());
    }

    [Fact]
    public async Task WhatACallHoldsIsReleasedWithIt()
    {
        await CallAsync("cluster_list_brokers", []);

        Assert.True(OfTheCall.Last?.Disposed);
    }

    [Theory]
    [InlineData(null, HttpStatusCode.OK)]
    [InlineData("https://agent.example.com", HttpStatusCode.OK)]
    [InlineData("https://evil.example.com", HttpStatusCode.Forbidden)]
    [InlineData("null", HttpStatusCode.Forbidden)]
    public async Task APageOfAnotherOriginIsRefused(string? origin, HttpStatusCode expected)
    {
        using var http = new HttpClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint)
        {
            Content = new StringContent("""{"jsonrpc":"2.0","id":1,"method":"tools/list"}""", Encoding.UTF8, "application/json"),
        };
        request.Headers.Accept.ParseAdd("application/json, text/event-stream");
        if (origin is not null)
            request.Headers.Add("Origin", origin);

        using var answer = await http.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(expected, answer.StatusCode);
    }

    private Uri Endpoint => new(
        _app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single() + "/mcp");

    private async Task<McpClient> ConnectAsync(Dictionary<string, string> headers) => await McpClient.CreateAsync(
        new HttpClientTransport(new HttpClientTransportOptions { Endpoint = Endpoint, AdditionalHeaders = headers }),
        cancellationToken: TestContext.Current.CancellationToken);

    private Task<CallToolResult> CallAsync(string tool, Dictionary<string, object?> arguments) =>
        _client.CallToolAsync(tool, arguments, cancellationToken: TestContext.Current.CancellationToken).AsTask();

    private static string TextOf(CallToolResult answer) => Assert.IsType<TextContentBlock>(Assert.Single(answer.Content)).Text;

    private sealed class OfTheCall : IDisposable
    {
        public static OfTheCall? Last { get; private set; }

        public OfTheCall() => Last = this;

        public bool Disposed { get; private set; }

        public void Dispose() => Disposed = true;
    }

    private sealed class FakeCluster : ClusterService.ClusterServiceBase
    {
        public static readonly TaskCompletionSource WatchEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task<PingResponse> Ping(PingRequest request, ServerCallContext context) =>
            throw new InvalidOperationException("broken");

        public override Task<GetClusterInfoResponse> GetClusterInfo(GetClusterInfoRequest request, ServerCallContext context)
        {
            var http = context.GetHttpContext();
            return Task.FromResult(new GetClusterInfoResponse
            {
                ClusterId = $"{http.Request.Headers.Authorization} from {http.Connection.RemoteIpAddress}",
            });
        }

        public override Task<ListBrokersResponse> ListBrokers(ListBrokersRequest request, ServerCallContext context)
        {
            context.GetHttpContext().RequestServices.GetRequiredService<OfTheCall>();
            return Task.FromResult(new ListBrokersResponse());
        }

        public override Task<ChangeRaftVoterResponse> AddRaftVoter(AddRaftVoterRequest request, ServerCallContext context) =>
            Task.FromResult(new ChangeRaftVoterResponse
            {
                Status = new ResponseStatus(),
                LeaderId = request.TimeoutMs + request.NodeId * (request.Listeners.Single().Port - 8003),
            });

        public override async Task WatchHealth(
            WatchHealthRequest request, IServerStreamWriter<HealthUpdate> responseStream, ServerCallContext context)
        {
            if (request.IntervalSeconds < 0)
                return;
            try
            {
                for (var i = 1; ; i++)
                {
                    await responseStream.WriteAsync(new HealthUpdate { BrokerCount = i }, context.CancellationToken);
                    await Task.Delay(TimeSpan.FromSeconds(request.IntervalSeconds), context.CancellationToken);
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException)
            {
                WatchEnded.TrySetResult();
            }
        }
    }

    private sealed class FakeTopics : TopicService.TopicServiceBase
    {
        public static readonly IReadOnlyList<string> Names = [.. Enumerable.Range(0, 250).Select(i => $"topic-{i:000}")];

        public override Task<CreateTopicResponse> CreateTopic(CreateTopicRequest request, ServerCallContext context) =>
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "100 % full\nand closed"));

        public override Task<DeleteTopicResponse> DeleteTopic(DeleteTopicRequest request, ServerCallContext context) =>
            Task.FromResult(new DeleteTopicResponse { Status = new ResponseStatus { ErrorCode = ErrorCode.UnknownTopicOrPartition } });

        public override Task<ListTopicsResponse> ListTopics(ListTopicsRequest request, ServerCallContext context) =>
            Task.FromResult(new ListTopicsResponse
            {
                Topics = { Names },
                TopicInfos = { Names.Select(name => new TopicSummary { Name = name }) },
            });
    }

    private sealed class FakeProducer : ProducerService.ProducerServiceBase
    {
        public override async Task<ProduceBatchResponse> ProduceBatch(
            IAsyncStreamReader<ProduceRequest> requestStream, ServerCallContext context)
        {
            var answer = new ProduceBatchResponse();
            await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
            {
                answer.TotalRecords++;
                answer.Responses.Add(new ProduceResponse { Topic = request.Topic, Offset = request.Record.Value.Length });
            }
            return answer;
        }
    }
}
