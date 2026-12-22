using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The calls that take a stream from the client over a WebSocket of the shipped broker (#352): records written in a
/// batch and in a conversation are read back over the third one, with nothing enabled for it.
/// </summary>
[Trait("Category", "Integration")]
public sealed class StreamsOverWebSocketTests
{
    [Fact(Timeout = 180_000)]
    public async Task WhatIsWrittenOverAWebSocketIsReadOverOne()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);

        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct);

            using (var batch = await OpenAsync("producer/produce-batch"))
            {
                await SendAsync(batch, Record("first"));
                await SendAsync(batch, Record("second"));
                await batch.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, ct);
                var answer = await ReceiveAsync(batch);
                Assert.True(answer.GetProperty("successfulRecords").GetInt32() == 2, $"{answer}\n{broker.Dump()}");
            }

            using (var stream = await OpenAsync("producer/produce-stream"))
            {
                await SendAsync(stream, Record("third"));
                Assert.Equal("2", (await ReceiveAsync(stream)).GetProperty("offset").GetString());
                await stream.CloseAsync(WebSocketCloseStatus.NormalClosure, null, ct);
                Assert.Equal(WebSocketCloseStatus.NormalClosure, stream.CloseStatus);
            }

            using (var consumer = await OpenAsync("consumer/consume-stream"))
            {
                await SendAsync(consumer, """{"type":"START","topic":"orders","partition":0,"offset":0}""");
                var values = new List<string>();
                while (values.Count < 3)
                {
                    values.AddRange((await ReceiveAsync(consumer)).GetProperty("records").EnumerateArray()
                        .Select(record => Encoding.UTF8.GetString(record.GetProperty("value").GetBytesFromBase64())));
                }
                Assert.Equal(["first", "second", "third"], values);
                await consumer.CloseAsync(WebSocketCloseStatus.NormalClosure, null, ct);
            }

            async Task<ClientWebSocket> OpenAsync(string call)
            {
                var socket = new ClientWebSocket();
                await socket.ConnectAsync(new Uri($"ws://127.0.0.1:{broker.RestPort}/v3/streams/{call}"), ct);
                return socket;
            }

            async Task<JsonElement> ReceiveAsync(ClientWebSocket socket)
            {
                var buffer = new byte[64 * 1024];
                var length = 0;
                while (true)
                {
                    var received = await socket.ReceiveAsync(buffer.AsMemory(length), ct);
                    Assert.True(received.MessageType == WebSocketMessageType.Text,
                        $"{(int?)socket.CloseStatus} {socket.CloseStatusDescription}\n{broker.Dump()}");
                    length += received.Count;
                    if (!received.EndOfMessage)
                        continue;
                    using var json = JsonDocument.Parse(buffer.AsMemory(0, length));
                    return json.RootElement.Clone();
                }
            }
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }

        Task SendAsync(ClientWebSocket socket, string message) =>
            socket.SendAsync(Encoding.UTF8.GetBytes(message), WebSocketMessageType.Text, endOfMessage: true, ct);
    }

    private static string Record(string value) => JsonSerializer.Serialize(
        new { topic = "orders", record = new { value = Convert.ToBase64String(Encoding.UTF8.GetBytes(value)) } });
}
