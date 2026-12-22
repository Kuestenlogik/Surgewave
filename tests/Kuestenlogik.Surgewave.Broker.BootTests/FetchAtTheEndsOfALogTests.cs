using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A consumer at either end of a log: at the end it waits for records and does not ask without a pause, and before the
/// beginning, where the retention has overtaken it, it is told so instead of waiting for good.
/// </summary>
[Trait("Category", "Integration")]
public sealed class FetchAtTheEndsOfALogTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 180_000)]
    public async Task AFetchAtTheEnd_WaitsForRecords_AndOneBeforeTheBeginningIsRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        var dir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dir, ct, "--Surgewave:GroupInitialRebalanceDelayMs=0");
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
            await admin.CreateTopicsAsync([new TopicSpecification { Name = "events", NumPartitions = 2, ReplicationFactor = 1 }]);

            // Nothing was ever written, and nothing comes: the wait is what was asked for.
            var clock = Stopwatch.StartNew();
            Assert.Equal((0, 0), await FetchAsync(broker, 0, maxWaitMs: 1000, minBytes: 1, ct));
            Assert.InRange(clock.ElapsedMilliseconds, 900, 20_000);
            clock.Restart();
            Assert.Equal((0, 0), await FetchAsync(broker, 0, maxWaitMs: 60_000, minBytes: 0, ct));
            Assert.InRange(clock.ElapsedMilliseconds, 0, 20_000);

            using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = broker.BootstrapServers, LingerMs = 0 }).Build();
            for (var i = 0; i < 6; i++)
                await producer.ProduceAsync(new TopicPartition("events", 0), new Message<string, string> { Key = "k", Value = $"{i}" }, ct);

            // A record ends the wait, and one that brings too little does not.
            clock.Restart();
            var waiting = FetchAsync(broker, 6, maxWaitMs: 60_000, minBytes: 1, ct);
            var forMore = FetchAsync(broker, 6, maxWaitMs: 3_000, minBytes: 1_000_000, ct);
            await Task.Delay(300, ct);
            Assert.False(waiting.IsCompleted);
            await producer.ProduceAsync(new TopicPartition("events", 0), new Message<string, string> { Key = "k", Value = "6" }, ct);
            var (error, bytes) = await waiting;
            Assert.Equal(0, error);
            Assert.InRange(bytes, 1, 1000);
            Assert.InRange(clock.ElapsedMilliseconds, 300, 40_000);
            Assert.Equal((0, bytes), await forMore);
            Assert.True(clock.ElapsedMilliseconds >= 2_900, $"{clock.ElapsedMilliseconds} ms");

            await admin.DeleteRecordsAsync([new TopicPartitionOffset("events", 0, 4)]);
            Assert.Equal((1, 0), await FetchAsync(broker, 2, maxWaitMs: 60_000, minBytes: 1, ct));
            Assert.Equal((1, 0), await FetchAsync(broker, 8, maxWaitMs: 60_000, minBytes: 1, ct));

            // Which a Kafka client takes for what auto.offset.reset says.
            Assert.Equal("4", await Task.Run(() =>
            {
                using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
                {
                    BootstrapServers = broker.BootstrapServers, GroupId = "g", AutoOffsetReset = AutoOffsetReset.Earliest,
                }).Build();
                consumer.Assign(new TopicPartitionOffset("events", 0, 1));
                return consumer.Consume(Bound)?.Message.Value;
            }, ct));

            // The native protocol has no reset: its consumer goes on with the oldest record there is.
            await using var native = new SurgewaveNativeClient("127.0.0.1", broker.KafkaPort);
            await native.ConnectAsync(ct);
            var received = await native.Messaging.ReceiveAsync("events", 0, 1, maxWaitMs: 5000, cancellationToken: ct);
            Assert.Equal("4", Encoding.UTF8.GetString(received.Messages[0].Value));
            await using var pushed = await native.Messaging.SubscribeAsync("events", [0], startOffset: 1, cancellationToken: ct);
            await foreach (var record in pushed.Records.WithCancellation(ct))
            {
                Assert.Equal("4", Encoding.UTF8.GetString(record.Value));
                break;
            }
        }
        finally
        {
            BrokerProcess.TryDelete(dir);
        }
    }

    // One Fetch v4 for both partitions, the second always from its beginning: the error and the size of the first.
    private static async Task<(int Error, int Bytes)> FetchAsync(BrokerProcess broker, long offset, int maxWaitMs, int minBytes, CancellationToken ct)
    {
        var body = new List<byte>();
        KafkaWire.Int16(body, 1); // api key: Fetch
        KafkaWire.Int16(body, 4); // version
        KafkaWire.Int32(body, 1); // correlation id
        KafkaWire.String(body, "fetch-test");
        KafkaWire.Int32(body, -1); // replica
        KafkaWire.Int32(body, maxWaitMs);
        KafkaWire.Int32(body, minBytes);
        KafkaWire.Int32(body, 1024 * 1024);
        body.Add(0); // read uncommitted
        KafkaWire.Int32(body, 1);
        KafkaWire.String(body, "events");
        KafkaWire.Int32(body, 2);
        foreach (var (partition, from) in new[] { (0, offset), (1, 0L) })
        {
            KafkaWire.Int32(body, partition);
            KafkaWire.Int64(body, from);
            KafkaWire.Int32(body, 1024 * 1024);
        }

        var response = await KafkaWire.ExchangeAsync(broker.KafkaPort, body, ct);
        var at = 4 + 4; // correlation id, throttle time
        Assert.Equal(1, KafkaWire.ReadInt32(response, ref at));
        KafkaWire.SkipString(response, ref at);
        Assert.Equal(2, KafkaWire.ReadInt32(response, ref at));
        Assert.Equal(0, KafkaWire.ReadInt32(response, ref at));
        var error = KafkaWire.ReadInt16(response, ref at);
        at += 8 + 8; // high watermark, last stable offset
        for (var aborted = KafkaWire.ReadInt32(response, ref at); aborted > 0; aborted--)
            at += 16;
        return (error, Math.Max(0, KafkaWire.ReadInt32(response, ref at)));
    }
}
