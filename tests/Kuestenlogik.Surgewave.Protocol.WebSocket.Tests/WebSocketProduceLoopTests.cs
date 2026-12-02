using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.WebSocket.Tests;

/// <summary>
/// Drives the produce endpoint of <see cref="WebSocketProtocolAdapter"/> end-to-end over a
/// scripted socket: a value becomes the value of a record a consumer reads,
/// value-less messages get an invalid_request reply, malformed JSON gets internal_error,
/// and binary frames are ignored.
/// </summary>
public sealed class WebSocketProduceLoopTests : IDisposable
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(15);

    private readonly LogManager _logManager = WebSocketAdapterTestHost.CreateInMemoryLogManager();

    public void Dispose() => _logManager.Dispose();

    private Task InvokeProduceAsync(ScriptedWebSocket socket, string topic, out WebSocketProtocolAdapter adapter)
    {
        adapter = WebSocketAdapterTestHost.CreateAdapter(_logManager);
        var endpoint = WebSocketAdapterTestHost.GetEndpoint(WebSocketAdapterTestHost.MapEndpoints(adapter), "/produce/");
        var context = WebSocketAdapterTestHost.CreateWebSocketContext(socket, topic);
        return endpoint(context);
    }

    [Fact]
    public async Task Produce_AValueIsTheValueOfARecordAConsumerReads()
    {
        // The value was handed to the log as if it were a record batch (#333): the log wrote a base offset and a
        // checksum over its first bytes, and no consumer could read a record from what was stored.
        const string topic = "ws-produce-roundtrip";
        var socket = new ScriptedWebSocket();
        socket.EnqueueText("""{"key":"sensor-7","value":"23.5"}""");
        socket.EnqueueText("""{"value":"a value that is longer than a record batch header, which is sixty-one bytes long"}""");

        await InvokeProduceAsync(socket, topic, out var adapter).WaitAsync(TestTimeout);

        Assert.Empty(socket.SentFrames); // no error replies
        Assert.Equal(0, adapter.ActiveConnections);

        var stored = await _logManager.ReadBatchesAsync(new TopicPartition { Topic = topic, Partition = 0 }, 0);
        var records = LogRecords.From(stored, 0);
        Assert.Equal(2, records.Count);
        Assert.Equal((0L, "sensor-7", "23.5"), (records[0].Offset, Text(records[0].Key), Text(records[0].Value)));
        Assert.Equal(1L, records[1].Offset);
        Assert.True(records[1].Key.IsEmpty);
        Assert.Equal(
            "a value that is longer than a record batch header, which is sixty-one bytes long", Text(records[1].Value));
    }

    [Fact]
    public async Task Produce_IsRefusedWithItsReason_WhereTheOtherProducePathsRefuse()
    {
        await _logManager.CreateTopicAsync(
            "ws-compacted", 1, config: new Dictionary<string, string> { ["cleanup.policy"] = "compact" },
            cancellationToken: TestContext.Current.CancellationToken);

        async Task<string?> ErrorOfAsync(string topic, string json, PayloadProducerOptions options)
        {
            var socket = new ScriptedWebSocket();
            socket.EnqueueText(json);
            var adapter = WebSocketAdapterTestHost.CreateAdapter(_logManager, produce: options);
            var endpoint = WebSocketAdapterTestHost.GetEndpoint(WebSocketAdapterTestHost.MapEndpoints(adapter), "/produce/");
            await endpoint(WebSocketAdapterTestHost.CreateWebSocketContext(socket, topic)).WaitAsync(TestTimeout);
            return socket.SentFrames.Count == 0
                ? null
                : WebSocketAdapterTestHost.ParseFrame(Assert.Single(socket.SentFrames)).GetProperty("error").GetString();
        }

        var creates = new PayloadProducerOptions { AutoCreateTopics = true };
        Assert.Equal("invalid_record", await ErrorOfAsync("ws-compacted", """{"value":"no key"}""", creates));
        Assert.Null(await ErrorOfAsync("ws-compacted", """{"key":"k","value":"with a key"}""", creates));
        Assert.Equal(
            "unknown_topic",
            await ErrorOfAsync("ws-no-such-topic", """{"value":"v"}""", new PayloadProducerOptions { AutoCreateTopics = false }));
        Assert.Null(_logManager.GetLog(new TopicPartition { Topic = "ws-no-such-topic", Partition = 0 }));
        Assert.Equal(
            "not_leader",
            await ErrorOfAsync("ws-led-elsewhere", """{"value":"v"}""", new PayloadProducerOptions { AutoCreateTopics = true, IsNotLedHere = _ => true }));
        Assert.Null(_logManager.GetLog(new TopicPartition { Topic = "ws-led-elsewhere", Partition = 0 }));
    }

    private static string Text(ReadOnlyMemory<byte> bytes) => System.Text.Encoding.UTF8.GetString(bytes.Span);

    [Fact]
    public async Task Produce_MessageWithoutValue_RepliesInvalidRequest()
    {
        const string topic = "ws-produce-no-value";
        var socket = new ScriptedWebSocket();
        socket.EnqueueText("{}");

        await InvokeProduceAsync(socket, topic, out var adapter).WaitAsync(TestTimeout);

        var frame = WebSocketAdapterTestHost.ParseFrame(Assert.Single(socket.SentFrames));
        Assert.Equal("invalid_request", frame.GetProperty("error").GetString());
        Assert.Equal("Message value is required", frame.GetProperty("message").GetString());
        Assert.Null(_logManager.GetLog(new TopicPartition { Topic = topic, Partition = 0 }));
        Assert.Equal(0, adapter.ActiveConnections);
    }

    [Fact]
    public async Task Produce_MalformedJson_RepliesInternalErrorAndKeepsListening()
    {
        const string topic = "ws-produce-malformed";
        var socket = new ScriptedWebSocket();
        socket.EnqueueText("{ not json at all");
        socket.EnqueueText("{}"); // loop continues after the error and processes the next frame

        await InvokeProduceAsync(socket, topic, out _).WaitAsync(TestTimeout);

        var frames = socket.SentFrames.Select(WebSocketAdapterTestHost.ParseFrame).ToList();
        Assert.Equal(2, frames.Count);
        Assert.Equal("internal_error", frames[0].GetProperty("error").GetString());
        Assert.Equal("invalid_request", frames[1].GetProperty("error").GetString());
    }

    [Fact]
    public async Task Produce_BinaryFrames_AreIgnored()
    {
        const string topic = "ws-produce-binary";
        var socket = new ScriptedWebSocket();
        socket.EnqueueBinary([1, 2, 3]);

        await InvokeProduceAsync(socket, topic, out _).WaitAsync(TestTimeout);

        Assert.Empty(socket.SentFrames);
        Assert.Null(_logManager.GetLog(new TopicPartition { Topic = topic, Partition = 0 }));
    }
}
