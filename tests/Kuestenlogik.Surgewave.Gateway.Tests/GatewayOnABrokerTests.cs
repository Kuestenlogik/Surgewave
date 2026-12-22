using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Tests;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Gateway.Services;
using Kuestenlogik.Surgewave.Gateway.WebSocket;
using Kuestenlogik.Surgewave.Gateway.WebSocket.Handlers;
using Kuestenlogik.Surgewave.Gateway.WebSocket.Subscriptions;
using Kuestenlogik.Surgewave.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Record = Kuestenlogik.Surgewave.Api.Grpc.Record;

namespace Kuestenlogik.Surgewave.Gateway.Tests;

/// <summary>
/// The gateway's services in front of a broker: what a caller gives and gets is what it would be on the broker's own gRPC
/// API (#145).
/// </summary>
public sealed class GatewayOnABrokerTests : IAsyncLifetime
{
    private const string Topic = "orders";
    private const long ThenMs = 1_700_000_000_000;

    /// <summary>How long a test may take to fail.</summary>
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private SurgewaveRuntime _runtime = null!;
    private GatewayConfig _config = null!;
    private ClusterRegistry _registry = null!;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private ProducerGatewayService Producer => new(_registry, NullLogger<ProducerGatewayService>.Instance);

    private ConsumerGatewayService Consumer => new(_registry, NullLogger<ConsumerGatewayService>.Instance);

    private ConsumerGroupGatewayService Groups => new(_registry, NullLogger<ConsumerGroupGatewayService>.Instance);

    public async ValueTask InitializeAsync()
    {
        _runtime = await SurgewaveRuntime.CreateBuilder()
            .WithPort(0)
            .WithStorageEngine(StorageEngines.Memory)
            .WithAutoCreateTopics(false)
            .Build()
            .StartAsync(Token);
        await _runtime.LogManager.CreateTopicAsync(Topic, 4, cancellationToken: Token);
        _config = new GatewayConfig
        {
            DefaultCluster = "here",
            Clusters = { ["here"] = new ClusterConfig { BrokerHost = "127.0.0.1", BrokerPort = _runtime.Port } },
        };
        _config.WebSocket.BatchDeliveryEnabled = false;
        _registry = new ClusterRegistry(_config, NullLogger<ClusterRegistry>.Instance);
        await _registry.ConnectAllAsync(Token);
    }

    public async ValueTask DisposeAsync()
    {
        await _registry.DisposeAsync();
        await _runtime.DisposeAsync();
    }

    [Fact]
    public async Task ARecordKeepsItsHeadersAndItsTimestamp()
    {
        var produced = await ProduceAsync(new ProduceRequest { Topic = Topic, Record = NewRecord("a", "first", ThenMs) });

        Assert.Equal(ErrorCode.None, produced.Status.ErrorCode);
        Assert.Equal(ThenMs, produced.Timestamp);
        var fetched = Assert.Single((await FetchAsync(Topic, 0)).Records);
        Assert.Equal(ThenMs, fetched.Timestamp);
        Assert.Equal("abc", fetched.Headers["trace"].ToStringUtf8());
        Assert.Equal("first", fetched.Value.ToStringUtf8());
    }

    [Fact]
    public async Task ARecordWithoutATimestampGetsTheBrokersTime()
    {
        // The broker reads a clock that is a few milliseconds coarse.
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1000;
        await ProduceAsync(new ProduceRequest { Topic = Topic, Record = NewRecord("a", "first", timestamp: 0) });

        var fetched = Assert.Single((await FetchAsync(Topic, 0)).Records);
        Assert.InRange(fetched.Timestamp, before, before + 60_000);
    }

    [Fact]
    public async Task WithoutAPartitionTheKeyDecides()
    {
        var produced = await ProduceAsync(new ProduceRequest { Topic = Topic, Partition = -1, Record = NewRecord("customer-7", "first", 0) });

        Assert.Equal(ErrorCode.None, produced.Status.ErrorCode);
        Assert.Equal(Core.Util.KeyPartition.Of("customer-7"u8, 4), produced.Partition);
        Assert.Single((await FetchAsync(Topic, produced.Partition)).Records);
    }

    [Fact]
    public async Task ARefusalSaysWhy()
    {
        var unknown = await ProduceAsync(new ProduceRequest { Topic = "nowhere", Record = NewRecord("a", "b", 0) });
        Assert.Equal(ErrorCode.UnknownTopicOrPartition, unknown.Status.ErrorCode);

        var cluster = await ProduceAsync(new ProduceRequest { ClusterId = "elsewhere", Topic = Topic, Record = NewRecord("a", "b", 0) });
        Assert.Equal(ErrorCode.InvalidRequest, cluster.Status.ErrorCode);

        // 15 in the native protocol, which is INVALID_REPLICATION_FACTOR in the API.
        await JoinAsync("workers");
        var heartbeat = await Groups.Heartbeat(
            new HeartbeatRequest { GroupId = "workers", MemberId = "nobody", GenerationId = 1 }, new TestServerCallContext(Token));
        Assert.Equal(ErrorCode.UnknownMemberId, heartbeat.Status.ErrorCode);
    }

    [Fact]
    public async Task AStreamBringsWhatIsThereInPartsOfTheSizeAskedFor()
    {
        for (var i = 0; i < 5; i++)
            await ProduceAsync(new ProduceRequest { Topic = Topic, Record = NewRecord("a", $"{i}", ThenMs + i) });

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Token);
        var answers = new Answers<ConsumeResponse>();
        var stream = Consumer.Consume(
            new ConsumeRequest { Topic = Topic, Offset = -2, MaxRecords = 2, MaxWaitMs = 100 }, answers, new TestServerCallContext(stop.Token));

        var records = new List<Record>();
        while (records.Count < 5)
        {
            var answer = await answers.Channel.Reader.ReadAsync(Token).AsTask().WaitAsync(Bound, Token);
            Assert.InRange(answer.Records.Count, 1, 2);
            records.AddRange(answer.Records);
        }

        await stop.CancelAsync();
        await stream;
        Assert.Equal(["0", "1", "2", "3", "4"], records.Select(r => r.Value.ToStringUtf8()));
        Assert.All(records, r => Assert.Equal("abc", r.Headers["trace"].ToStringUtf8()));
    }

    [Fact]
    public async Task HeadersGoThroughTheWebSocketBothWays()
    {
        var socket = new RecordingSocket();
        await using var session = new WebSocketSession(socket, "here", null, _config.WebSocket, NullLogger<WebSocketSession>.Instance);
        var sending = session.RunSendLoopAsync();
        var handler = new ProduceHandler(_registry, NullLogger<ProduceHandler>.Instance);

        await handler.HandleProduceAsync(session, "1", Encoding.UTF8.GetBytes(
            """{"type":"produce","id":"1","payload":{"topic":"orders","partition":0,"value":"{ }","headers":{"trace":"one"}}}"""));
        await handler.HandleProduceBatchAsync(session, "2", Encoding.UTF8.GetBytes(
            """{"type":"produce_batch","id":"2","payload":{"topic":"orders","records":[{"partition":0,"value":"{ }","headers":{"trace":"two"}}]}}"""));
        await socket.NextAsync();
        await socket.NextAsync();

        await using var subscriptions = new SubscriptionManager(session, _registry, _config, NullLogger<SubscriptionManager>.Instance);
        var (_, error) = await subscriptions.SubscribeAsync(Topic, [0], "earliest", null, Token);
        Assert.Null(error);

        Assert.Equal("one", TraceOf(await socket.NextAsync()));
        Assert.Equal("two", TraceOf(await socket.NextAsync()));
        await session.CloseAsync();
        await sending;
    }

    private static string? TraceOf(JsonElement message)
        => message.GetProperty("payload").GetProperty("headers").GetProperty("trace").GetString();

    private Task<ProduceResponse> ProduceAsync(ProduceRequest request) => Producer.Produce(request, new TestServerCallContext(Token));

    private async Task<PartitionFetchResult> FetchAsync(string topic, int partition)
    {
        var request = new FetchRequest { MaxWaitMs = 100 };
        request.Partitions.Add(new TopicPartitionOffset { Topic = topic, Partition = partition });
        return Assert.Single((await Consumer.Fetch(request, new TestServerCallContext(Token))).Results);
    }

    private async Task JoinAsync(string group)
    {
        var request = new JoinGroupRequest { GroupId = group, ProtocolType = "consumer", SessionTimeoutMs = 30_000, RebalanceTimeoutMs = 30_000 };
        request.Protocols.Add(new GroupProtocol { Name = "range", Metadata = ByteString.Empty });
        await Groups.JoinGroup(request, new TestServerCallContext(Token));
    }

    private static Record NewRecord(string key, string value, long timestamp) => new()
    {
        Key = ByteString.CopyFromUtf8(key),
        Value = ByteString.CopyFromUtf8(value),
        Timestamp = timestamp,
        Headers = { ["trace"] = ByteString.CopyFromUtf8("abc") },
    };

    private sealed class Answers<T> : IServerStreamWriter<T>
    {
        public Channel<T> Channel { get; } = System.Threading.Channels.Channel.CreateUnbounded<T>();

        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(T message) => WriteAsync(message, CancellationToken.None);

        // As a real one does; the interface's own refuses a token.
        public Task WriteAsync(T message, CancellationToken cancellationToken) => Channel.Writer.WriteAsync(message, cancellationToken).AsTask();
    }

    /// <summary>An open socket that keeps what is sent to the client.</summary>
    private sealed class RecordingSocket : System.Net.WebSockets.WebSocket
    {
        private readonly Channel<byte[]> _sent = Channel.CreateUnbounded<byte[]>();
        private WebSocketState _state = WebSocketState.Open;

        public override WebSocketCloseStatus? CloseStatus => null;

        public override string? CloseStatusDescription => null;

        public override WebSocketState State => _state;

        public override string? SubProtocol => null;

        public async Task<JsonElement> NextAsync()
        {
            var message = JsonDocument.Parse(await _sent.Reader.ReadAsync(Token).AsTask().WaitAsync(Bound, Token)).RootElement;
            Assert.DoesNotContain("error", message.GetProperty("type").GetString(), StringComparison.Ordinal);
            return message;
        }

        public override void Abort() => _state = WebSocketState.Aborted;

        public override Task CloseAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken)
            => CloseOutputAsync(closeStatus, statusDescription, cancellationToken);

        public override Task CloseOutputAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken)
        {
            _state = WebSocketState.Closed;
            return Task.CompletedTask;
        }

        public override void Dispose() => _sent.Writer.TryComplete();

        public override Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer, CancellationToken cancellationToken)
            => Task.FromException<WebSocketReceiveResult>(new NotSupportedException());

        public override Task SendAsync(
            ArraySegment<byte> buffer, System.Net.WebSockets.WebSocketMessageType messageType, bool endOfMessage, CancellationToken cancellationToken)
            => _sent.Writer.WriteAsync(buffer.ToArray(), cancellationToken).AsTask();
    }
}
