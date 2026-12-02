using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// A payload an adapter is handed becomes the value of a record a consumer reads (#333), and is refused where the
/// other produce paths refuse. The MQTT, AMQP and WebSocket adapters handed the payload to the log as if it were a
/// record batch.
/// </summary>
public sealed class PayloadProducerTests : IDisposable
{
    private readonly LogManager _logManager = TestLogManager.CreateInMemory();

    public void Dispose() => _logManager.Dispose();

    [Theory]
    [InlineData("23.5")] // shorter than a batch header, which has no place for what the log writes into one
    [InlineData("a payload that is longer than the sixty-one bytes of a record batch header, as most payloads are")]
    public async Task APayloadIsTheValueOfOneRecordWithItsKey(string payload)
    {
        var ct = TestContext.Current.CancellationToken;
        var producer = new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true });

        var first = await producer.ProduceAsync("readings", Bytes("sensor-7"), Bytes(payload), ct);
        var second = await producer.ProduceAsync("readings", default, Bytes(payload), ct);

        Assert.Equal(new PayloadProduceResult(PayloadProduceStatus.Appended, 0, 0), first);
        Assert.Equal(new PayloadProduceResult(PayloadProduceStatus.Appended, 0, 1), second);

        var records = LogRecords.From(await _logManager.ReadBatchesAsync(Partition("readings"), 0, cancellationToken: ct), 0);
        Assert.Equal(2, records.Count);
        Assert.Equal((0L, "sensor-7", payload), (records[0].Offset, Text(records[0].Key), Text(records[0].Value)));
        Assert.Equal((1L, "", payload), (records[1].Offset, Text(records[1].Key), Text(records[1].Value)));
    }

    [Fact]
    public async Task ATopicThatDoesNotExistIsCreatedOnlyWhereTopicsAreCreatedOnFirstUse()
    {
        var ct = TestContext.Current.CancellationToken;
        var refuses = new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = false });
        var creates = new PayloadProducer(
            _logManager, new PayloadProducerOptions { AutoCreateTopics = true, DefaultNumPartitions = 3 });

        var refused = await refuses.ProduceAsync("new-topic", default, Bytes("v"), ct);
        Assert.Equal(PayloadProduceStatus.UnknownTopic, refused.Status);
        Assert.Null(_logManager.GetTopicMetadata("new-topic"));
        Assert.Null(_logManager.GetLog(Partition("new-topic")));

        Assert.True((await creates.ProduceAsync("new-topic", default, Bytes("v"), ct)).IsAppended);
        Assert.Equal(3, _logManager.GetTopicMetadata("new-topic")!.PartitionCount);

        // Once it exists it is written to, whatever the setting.
        Assert.True((await refuses.ProduceAsync("new-topic", default, Bytes("v"), ct)).IsAppended);
    }

    [Fact]
    public async Task APartitionLedElsewhereIsNotWrittenTo()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync("led-elsewhere", 1, cancellationToken: ct);
        var producer = new PayloadProducer(
            _logManager,
            new PayloadProducerOptions { AutoCreateTopics = true, IsNotLedHere = tp => tp.Topic != "led-here" });

        Assert.Equal(PayloadProduceStatus.NotLeader, (await producer.ProduceAsync("led-elsewhere", default, Bytes("v"), ct)).Status);
        Assert.Equal(0, _logManager.GetLog(Partition("led-elsewhere"))?.NextOffset ?? 0);

        // Nor is a topic this broker holds nothing of created over the cluster's.
        Assert.Equal(PayloadProduceStatus.NotLeader, (await producer.ProduceAsync("the-clusters", default, Bytes("v"), ct)).Status);
        Assert.Null(_logManager.GetTopicMetadata("the-clusters"));

        Assert.True((await producer.ProduceAsync("led-here", default, Bytes("v"), ct)).IsAppended);
    }

    [Fact]
    public async Task ACompactedTopicTakesNoPayloadWithoutAKey()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(
            "latest-by-key", 1, config: new Dictionary<string, string> { ["cleanup.policy"] = "compact" }, cancellationToken: ct);
        var producer = new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true });

        var refused = await producer.ProduceAsync("latest-by-key", default, Bytes("v"), ct);

        Assert.Equal(PayloadProduceStatus.InvalidRecord, refused.Status);
        Assert.Contains(CompactedTopicKeys.Refusal, refused.Describe("latest-by-key"), StringComparison.Ordinal);
        Assert.Equal(0, _logManager.GetLog(Partition("latest-by-key"))?.NextOffset ?? 0);
        Assert.True((await producer.ProduceAsync("latest-by-key", Bytes("k"), Bytes("v"), ct)).IsAppended);
    }

    private static TopicPartition Partition(string topic) => new() { Topic = topic, Partition = 0 };

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static string Text(ReadOnlyMemory<byte> bytes) => Encoding.UTF8.GetString(bytes.Span);
}
