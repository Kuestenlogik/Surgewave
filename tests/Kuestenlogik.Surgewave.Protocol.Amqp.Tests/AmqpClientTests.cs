using System.Text;
using System.Threading.Channels;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Queue;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Amqp.Tests;

/// <summary>
/// What an AMQP 0.9.1 client is promised (#335): a publish in confirm mode is answered with what became of it, the
/// properties of a message arrive with it, a consumer gets every partition of its topic, and what it did not
/// acknowledge is there for the next one.
/// </summary>
public sealed class AmqpClientTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private const string LedNowhere = "led-nowhere";

    private readonly LogManager _logManager = TestLogManager.CreateInMemory();
    private readonly int _port = TestPorts.Reserve(1)[0];
    private readonly List<IConnection> _connections = [];
    private QueueViewManager _queues = null!;
    private AmqpBrokerAdapter _adapter = null!;

    public async ValueTask InitializeAsync()
    {
        _queues = new QueueViewManager(new QueueViewConfig { Enabled = true }, NullLoggerFactory.Instance, _logManager);
        _adapter = await StartAdapterAsync(_port, _queues);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var connection in _connections)
            await connection.DisposeAsync();
        await _adapter.StopAsync(CancellationToken.None);
        _adapter.Dispose();
        await _queues.DisposeAsync();
        _logManager.Dispose();
    }

    [Fact]
    public async Task APublishInConfirmModeIsAnsweredWithWhatBecameOfIt()
    {
        var ct = TestContext.Current.CancellationToken;
        // The client completes a publish of such a channel once it is confirmed, and throws when it is nacked.
        var channel = await OpenChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

        await channel.BasicPublishAsync("", "confirmed", Encoding.UTF8.GetBytes("v0"), ct).AsTask().WaitAsync(Bound, ct);
        Assert.Equal(1, _logManager.GetLog(new TopicPartition { Topic = "confirmed", Partition = 0 })!.NextOffset);

        await Assert.ThrowsAsync<PublishException>(() =>
            channel.BasicPublishAsync("", LedNowhere, Encoding.UTF8.GetBytes("v"), ct).AsTask().WaitAsync(Bound, ct));

        // The one after a refused publish has the next number, and an empty body is a message.
        await channel.BasicPublishAsync("", "confirmed", ReadOnlyMemory<byte>.Empty, ct).AsTask().WaitAsync(Bound, ct);
        Assert.Equal(2, _logManager.GetLog(new TopicPartition { Topic = "confirmed", Partition = 0 })!.NextOffset);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PropertiesAndALargeBodyArriveAsTheyWerePublished(bool withQueueView)
    {
        var ct = TestContext.Current.CancellationToken;
        using var plain = withQueueView ? null : await StartAdapterAsync(TestPorts.Reserve(1)[0], queues: null);
        var channel = await OpenChannelAsync(port: plain is null ? null : _plainPort);
        var deliveries = await ConsumeAsync(channel, "with-properties", autoAck: true);

        // Larger than a frame of the connection.
        var body = new byte[300_000];
        new Random(5).NextBytes(body);
        var properties = new BasicProperties
        {
            ContentType = "application/octet-stream",
            DeliveryMode = DeliveryModes.Persistent,
            Priority = 4,
            CorrelationId = "c-1",
            ReplyTo = "answers",
            MessageId = "m-1",
            Timestamp = new AmqpTimestamp(1_700_000_000),
            Type = "order",
            AppId = "shop",
            Headers = new Dictionary<string, object?>
            {
                ["trace"] = "a1",
                ["attempt"] = 3,
                ["last"] = true,
                ["ratio"] = 0.5,
                ["price"] = -12.75m,
                ["nested"] = new Dictionary<string, object?> { ["left"] = "out" },
            },
        };
        await channel.BasicPublishAsync("", "with-properties", mandatory: false, properties, body, ct).AsTask().WaitAsync(Bound, ct);

        var delivery = await NextAsync(deliveries);
        Assert.Equal(body, delivery.Body);
        var got = delivery.Properties;
        Assert.Equal(
            ("application/octet-stream", DeliveryModes.Persistent, (byte)4, "c-1", "answers", "m-1", 1_700_000_000L, "order", "shop"),
            (got.ContentType, got.DeliveryMode, got.Priority, got.CorrelationId, got.ReplyTo, got.MessageId, got.Timestamp.UnixTime, got.Type, got.AppId));
        Assert.Equal(
            new Dictionary<string, string> { ["trace"] = "a1", ["attempt"] = "3", ["last"] = "true", ["ratio"] = "0.5", ["price"] = "-12.75" },
            got.Headers!.ToDictionary(h => h.Key, h => Encoding.UTF8.GetString((byte[])h.Value!)));
        if (plain is not null)
            await plain.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task AConsumerGetsTheRecordsOfEveryPartition_WithTheHeadersOfAnotherProtocolsProducer()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync("spread", 3, cancellationToken: ct);
        var channel = await OpenChannelAsync();
        var deliveries = await ConsumeAsync(channel, "spread", autoAck: true);

        var producer = new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = false });
        for (var partition = 0; partition < 3; partition++)
        {
            await producer.ProduceAsync(
                new PayloadRecord
                {
                    Topic = "spread",
                    Partition = partition,
                    Value = Encoding.UTF8.GetBytes($"p{partition}"),
                    Headers = RecordHeaders.EncodeText([new("source", "kafka")]),
                    Timestamp = 1_700_000_000_500,
                }, ct);
        }

        var got = new List<Delivery>();
        while (got.Count < 3)
            got.Add(await NextAsync(deliveries));
        Assert.Equal(["p0", "p1", "p2"], got.Select(d => Encoding.UTF8.GetString(d.Body)).Order());
        Assert.All(got, d => Assert.Equal("kafka", Encoding.UTF8.GetString((byte[])d.Properties.Headers!["source"]!)));
        Assert.All(got, d => Assert.Equal(1_700_000_000, d.Properties.Timestamp.UnixTime));
    }

    [Fact]
    public async Task WhatAConsumerDidNotAcknowledgeGoesToTheNextOne_AndWhatNeedsNoAcknowledgementIsDone()
    {
        var ct = TestContext.Current.CancellationToken;
        var first = await OpenChannelAsync();
        var deliveries = await ConsumeAsync(first, "work", autoAck: false);
        foreach (var body in new[] { "done", "left" })
            await first.BasicPublishAsync("", "work", Encoding.UTF8.GetBytes(body), ct).AsTask().WaitAsync(Bound, ct);
        var done = await NextAsync(deliveries);
        var left = await NextAsync(deliveries);
        Assert.Equal((1UL, 2UL, "left"), (done.Tag, left.Tag, Encoding.UTF8.GetString(left.Body)));
        await first.BasicAckAsync(done.Tag, multiple: false, ct);
        await first.CloseAsync(ct).WaitAsync(Bound, ct);

        // Long before its visibility timeout, and marked as delivered before.
        var second = await OpenChannelAsync();
        var again = await NextAsync(await ConsumeAsync(second, "work", autoAck: true));
        Assert.Equal(("left", true), (Encoding.UTF8.GetString(again.Body), again.Redelivered));

        // The acknowledgement of an automatic one is the broker's, right after the delivery; the publish after it on
        // the same consumer comes only once that is done.
        await second.BasicPublishAsync("", "work", Encoding.UTF8.GetBytes("next"), ct).AsTask().WaitAsync(Bound, ct);
        await second.CloseAsync(ct).WaitAsync(Bound, ct);
        Assert.Equal(0, _queues.Get("work")!.GetInFlightMessages().Count(m => Encoding.UTF8.GetString(m.Body) == "left"));
    }

    [Fact]
    public async Task ACancelledConsumerGetsNothingMore_AndMayAcknowledgeWhatItGot()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = await OpenChannelAsync();
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, ct).WaitAsync(Bound, ct);
        var cancelled = await ConsumeAsync(channel, "handed-over", autoAck: false, tag: "cancelled");
        await channel.BasicPublishAsync("", "handed-over", Encoding.UTF8.GetBytes("one"), ct).AsTask().WaitAsync(Bound, ct);
        var one = await NextAsync(cancelled);

        await channel.BasicCancelAsync("cancelled", noWait: false, ct).WaitAsync(Bound, ct);
        await channel.BasicPublishAsync("", "handed-over", Encoding.UTF8.GetBytes("two"), ct).AsTask().WaitAsync(Bound, ct);
        var two = await NextAsync(await ConsumeAsync(channel, "handed-over", autoAck: false));

        Assert.Equal(("one", "two"), (Encoding.UTF8.GetString(one.Body), Encoding.UTF8.GetString(two.Body)));
        Assert.False(cancelled.TryRead(out _));
        await channel.BasicAckAsync(two.Tag, multiple: true, ct);
        await channel.CloseAsync(ct).WaitAsync(Bound, ct);
        Assert.Empty(_queues.Get("handed-over")!.GetInFlightMessages());
    }

    private int? _plainPort;

    private async Task<AmqpBrokerAdapter> StartAdapterAsync(int port, IQueueViewManager? queues)
    {
        if (queues is null)
            _plainPort = port;
        var adapter = new AmqpBrokerAdapter(
            Options.Create(new AmqpConfig { Enabled = true, Port = port }),
            _logManager,
            new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true, IsNotLedHere = tp => tp.Topic == LedNowhere }),
            NullLogger<AmqpBrokerAdapter>.Instance,
            queues);
        await adapter.StartAsync(TestContext.Current.CancellationToken);
        await adapter.Listening.WaitAsync(Bound, TestContext.Current.CancellationToken);
        return adapter;
    }

    private async Task<IChannel> OpenChannelAsync(CreateChannelOptions? options = null, int? port = null)
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await new ConnectionFactory { HostName = "127.0.0.1", Port = port ?? _port }.CreateConnectionAsync(ct).WaitAsync(Bound, ct);
        _connections.Add(connection);
        return await connection.CreateChannelAsync(options, ct).WaitAsync(Bound, ct);
    }

    private static async Task<ChannelReader<Delivery>> ConsumeAsync(IChannel channel, string queue, bool autoAck, string tag = "")
    {
        var ct = TestContext.Current.CancellationToken;
        var deliveries = Channel.CreateUnbounded<Delivery>();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, d) =>
        {
            deliveries.Writer.TryWrite(new Delivery(d.DeliveryTag, d.Redelivered, d.Body.ToArray(), new BasicProperties(d.BasicProperties)));
            return Task.CompletedTask;
        };
        await channel.BasicConsumeAsync(queue, autoAck, tag, consumer, ct).WaitAsync(Bound, ct);
        return deliveries.Reader;
    }

    private static async Task<Delivery> NextAsync(ChannelReader<Delivery> deliveries)
    {
        var ct = TestContext.Current.CancellationToken;
        return await deliveries.ReadAsync(ct).AsTask().WaitAsync(Bound, ct);
    }

    private sealed record Delivery(ulong Tag, bool Redelivered, byte[] Body, IReadOnlyBasicProperties Properties);
}
