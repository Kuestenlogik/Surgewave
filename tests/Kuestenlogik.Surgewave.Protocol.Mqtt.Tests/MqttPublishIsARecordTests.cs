using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Mqtt.Tests;

/// <summary>
/// What an MQTT client publishes is a record a consumer of the topic reads (#333). The adapter handed the payload
/// to the log as if it were a record batch: the log wrote a base offset and a checksum over its first bytes.
/// </summary>
/// <remarks>
/// The adapter on a port of its own, and an MQTT client over TCP. A publish with QoS 1 is answered once the adapter
/// has stored or refused it, which is the wait.
/// </remarks>
public sealed class MqttPublishIsARecordTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly LogManager _logManager = TestLogManager.CreateInMemory();
    private readonly int _port = TestPorts.Reserve(1)[0];
    private MqttProtocolAdapter _adapter = null!;
    private IMqttClient _client = null!;

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _adapter = new MqttProtocolAdapter(
            Options.Create(new MqttConfig { Enabled = true, Port = _port, TopicPrefix = "mqtt." }),
            new PayloadProducer(
                _logManager,
                new PayloadProducerOptions { AutoCreateTopics = true, IsNotLedHere = tp => tp.Topic == "mqtt.led.elsewhere" }),
            NullLogger<MqttProtocolAdapter>.Instance);
        await _adapter.StartAsync(ct);
        await _adapter.Listening.WaitAsync(Bound, ct);

        _client = new MqttClientFactory().CreateMqttClient();
        await _client.ConnectAsync(
            new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", _port).WithProtocolVersion(MQTTnet.Formatter.MqttProtocolVersion.V500).Build(),
            ct).WaitAsync(Bound, ct);
    }

    public async ValueTask DisposeAsync()
    {
        _client.Dispose();
        await _adapter.StopAsync(CancellationToken.None);
        _adapter.Dispose();
        _logManager.Dispose();
    }

    [Fact]
    public async Task APublishedPayloadIsTheValueOfARecordKeyedByItsMqttTopic()
    {
        var ct = TestContext.Current.CancellationToken;

        var first = await PublishAsync("sensors/temperature", "23.5", ct);
        var second = await PublishAsync("sensors/temperature", "a reading that is longer than a record batch header, which is sixty-one bytes", ct);

        // Stored, and nobody subscribed: MQTT 5 says so, and it is no failure.
        Assert.Equal(MqttClientPublishReasonCode.NoMatchingSubscribers, first.ReasonCode);
        Assert.Equal(MqttClientPublishReasonCode.NoMatchingSubscribers, second.ReasonCode);

        var partition = new TopicPartition { Topic = "mqtt.sensors.temperature", Partition = 0 };
        var records = LogRecords.From(await _logManager.ReadBatchesAsync(partition, 0, cancellationToken: ct), 0);
        Assert.Equal([0L, 1], records.Select(r => r.Offset));
        Assert.Equal("23.5", Encoding.UTF8.GetString(records[0].Value.Span));
        Assert.Equal(
            "a reading that is longer than a record batch header, which is sixty-one bytes",
            Encoding.UTF8.GetString(records[1].Value.Span));
        Assert.All(records, r => Assert.Equal("sensors/temperature", Encoding.UTF8.GetString(r.Key.Span)));
    }

    [Fact]
    public async Task APublishTheLogDoesNotTakeIsRefusedToThePublisher()
    {
        var ct = TestContext.Current.CancellationToken;

        var refused = await PublishAsync("led/elsewhere", "23.5", ct);

        Assert.Equal(MqttClientPublishReasonCode.ImplementationSpecificError, refused.ReasonCode);
        Assert.Contains("does not lead mqtt.led.elsewhere-0", refused.ReasonString, StringComparison.Ordinal);
        Assert.Null(_logManager.GetLog(new TopicPartition { Topic = "mqtt.led.elsewhere", Partition = 0 }));
    }

    [Fact]
    public async Task UserPropertiesAndWhatAMessageSaysAboutItsPayloadAreHeaders()
    {
        var ct = TestContext.Current.CancellationToken;

        await _client.PublishAsync(
            new MqttApplicationMessageBuilder()
                .WithTopic("sensors/pressure")
                .WithPayload("1013")
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithUserProperty("unit", Encoding.UTF8.GetBytes("hPa"))
                .WithContentType("text/plain")
                .WithResponseTopic("sensors/pressure/answers")
                .WithCorrelationData([1, 2])
                .Build(),
            ct).WaitAsync(Bound, ct);

        var partition = new TopicPartition { Topic = "mqtt.sensors.pressure", Partition = 0 };
        var record = Assert.Single(LogRecords.From(await _logManager.ReadBatchesAsync(partition, 0, cancellationToken: ct), 0));
        Assert.Equal(
            [("unit", "hPa"), ("mqtt.content-type", "text/plain"), ("mqtt.response-topic", "sensors/pressure/answers"), ("mqtt.correlation-data", "\u0001\u0002")],
            RecordHeaders.Decode(record.Headers).Select(h => (h.Key, Encoding.UTF8.GetString(h.Value.Span))));
    }

    private Task<MqttClientPublishResult> PublishAsync(string topic, string payload, CancellationToken ct) =>
        _client.PublishAsync(
            new MqttApplicationMessageBuilder()
                .WithTopic(topic)
                .WithPayload(payload)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build(),
            ct).WaitAsync(Bound, ct);
}
