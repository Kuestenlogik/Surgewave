using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Amqp.Tests;

/// <summary>
/// What an AMQP client publishes is a record a consumer of the topic reads, and what it is delivered is a record's
/// value (#333). The adapter handed a body to the log as if it were a record batch, and delivered each batch of
/// the log, header and all, as one body.
/// </summary>
/// <remarks>
/// The adapter on a port of its own and an AMQP 0.9.1 client over TCP. A publish is not answered in AMQP 0.9.1
/// without confirm mode, which the adapter does not have; a method the broker answers on the same channel after it
/// is the wait, since the adapter takes a connection's frames in order.
/// </remarks>
public sealed class AmqpPublishIsARecordTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly LogManager _logManager = TestLogManager.CreateInMemory();
    private readonly int _port = TestPorts.Reserve(1)[0];
    private AmqpBrokerAdapter _adapter = null!;
    private IConnection _connection = null!;
    private IChannel _channel = null!;

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _adapter = new AmqpBrokerAdapter(
            Options.Create(new AmqpConfig { Enabled = true, Port = _port }),
            _logManager,
            new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true }),
            NullLogger<AmqpBrokerAdapter>.Instance);
        await _adapter.StartAsync(ct);
        await _adapter.Listening.WaitAsync(Bound, ct);

        var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = _port };
        _connection = await factory.CreateConnectionAsync(ct).WaitAsync(Bound, ct);
        _channel = await _connection.CreateChannelAsync(cancellationToken: ct).WaitAsync(Bound, ct);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _channel.DisposeAsync();
            await _connection.DisposeAsync();
        }
        finally
        {
            await _adapter.StopAsync(CancellationToken.None);
            _adapter.Dispose();
            _logManager.Dispose();
        }
    }

    [Fact]
    public async Task APublishedBodyIsARecordsValue_AndADeliveryIsARecordsValue()
    {
        var ct = TestContext.Current.CancellationToken;
        var topic = AmqpTopicMapper.MapToSurgewaveTopic("", "orders", AmqpExchangeType.Direct);
        const string longBody = "an order that is longer than a record batch header, which is sixty-one bytes long";

        await _channel.BasicPublishAsync("", "orders", Encoding.UTF8.GetBytes("23.5"), ct).AsTask().WaitAsync(Bound, ct);
        await _channel.BasicPublishAsync("", "orders", Encoding.UTF8.GetBytes(longBody), ct).AsTask().WaitAsync(Bound, ct);
        // Answered after the two publishes before it on this channel have been taken.
        await _channel.QueueDeclareAsync(topic, durable: false, exclusive: false, autoDelete: false, cancellationToken: ct).WaitAsync(Bound, ct);

        var partition = new TopicPartition { Topic = topic, Partition = 0 };
        var records = LogRecords.From(await _logManager.ReadBatchesAsync(partition, 0, cancellationToken: ct), 0);
        Assert.Equal(["23.5", longBody], records.Select(r => Encoding.UTF8.GetString(r.Value.Span)));
        Assert.All(records, r => Assert.Equal("orders", Encoding.UTF8.GetString(r.Key.Span)));

        // A batch of three records a Kafka producer wrote is three deliveries.
        await _logManager.AppendBatchAsync(partition, TestRecordBatch.Create(recordCount: 3), ct);

        var delivered = new List<string>();
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += (_, delivery) =>
        {
            lock (delivered)
            {
                delivered.Add(Encoding.UTF8.GetString(delivery.Body.Span));
                if (delivered.Count == 5)
                    all.TrySetResult();
            }

            return Task.CompletedTask;
        };
        await _channel.BasicConsumeAsync(topic, autoAck: true, consumer, ct).WaitAsync(Bound, ct);
        await all.Task.WaitAsync(Bound, ct);

        Assert.Equal(["23.5", longBody, "v0", "v1", "v2"], delivered);
    }
}
