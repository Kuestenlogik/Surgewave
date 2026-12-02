using Confluent.Kafka;
using Kuestenlogik.Surgewave.Testing;
using MQTTnet;
using MQTTnet.Protocol;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// What an MQTT client publishes to the shipped broker, a Kafka consumer reads as a record (#333).
/// </summary>
/// <remarks>
/// The MQTT adapter handed the payload to the log as if it were a record batch: the log wrote a base offset and a
/// checksum over its first bytes, and a Kafka consumer found no record in what was stored. The shipped broker with
/// the MQTT plugin installed into a plugin directory of its own, as an operator installs it; a publish with QoS 1 is
/// answered once the broker has stored it, and a consumer's Consume is the wait for the record.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class MqttPublishIsReadOverKafkaTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 240_000)]
    public async Task APayloadPublishedOverMqttIsARecordAKafkaConsumerReads()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        var plugins = Path.Combine(dataDir, "installed-plugins");
        Directory.CreateDirectory(dataDir);
        InstallMqttPlugin(plugins);
        var mqttPort = TestPorts.Reserve(1)[0];

        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct,
                $"--Surgewave:PluginsDirectory={plugins}",
                "--Surgewave:Mqtt:Enabled=true",
                $"--Surgewave:Mqtt:Port={mqttPort}",
                "--Surgewave:Mqtt:TopicPrefix=mqtt.");
            await broker.WaitForLineAsync($"MQTT protocol adapter listening on port {mqttPort}", ct);

            using var mqtt = new MqttClientFactory().CreateMqttClient();
            await mqtt.ConnectAsync(
                new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", mqttPort).Build(), ct).WaitAsync(Bound, ct);
            foreach (var payload in new[] { "23.5", LongPayload })
            {
                var published = await mqtt.PublishAsync(
                    new MqttApplicationMessageBuilder()
                        .WithTopic("sensors/temperature")
                        .WithPayload(payload)
                        .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                        .Build(),
                    ct).WaitAsync(Bound, ct);
                Assert.True(published.IsSuccess, $"the publish of '{payload}' was answered {published.ReasonCode}\n{broker.Dump()}");
            }

            using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
            {
                BootstrapServers = broker.BootstrapServers,
                GroupId = "mqtt-readers",
                EnableAutoCommit = false,
            }).Build();
            consumer.Assign(new TopicPartitionOffset("mqtt.sensors.temperature", 0, Offset.Beginning));

            var first = consumer.Consume(Bound);
            var second = consumer.Consume(Bound);

            Assert.True(first is not null && second is not null, $"a Kafka consumer read no record of what was published\n{broker.Dump()}");
            Assert.Equal((0L, "sensors/temperature", "23.5"), (first!.Offset.Value, first.Message.Key, first.Message.Value));
            Assert.Equal((1L, "sensors/temperature", LongPayload), (second!.Offset.Value, second.Message.Key, second.Message.Value));
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private const string LongPayload = "a reading that is longer than a record batch header, which is sixty-one bytes long";

    // The plugin's folder as its package installs it: its assembly and manifest, built next to the broker, and the
    // MQTT library it runs on, which this test project is built with.
    private static void InstallMqttPlugin(string pluginsDirectory)
    {
        var target = Path.Combine(pluginsDirectory, "kuestenlogik.surgewave.protocol.mqtt");
        Directory.CreateDirectory(target);

        var brokerOutput = new DirectoryInfo(Path.GetDirectoryName(BrokerProcess.ResolveBrokerDll())!);
        var pluginOutput = Path.Combine(
            brokerOutput.Parent!.Parent!.FullName, "Kuestenlogik.Surgewave.Protocol.Mqtt", brokerOutput.Name);
        foreach (var file in new[]
                 {
                     "Kuestenlogik.Surgewave.Protocol.Mqtt.dll", "Kuestenlogik.Surgewave.Protocol.Mqtt.deps.json",
                     "plugin.json", "pluginsettings.json",
                 })
        {
            File.Copy(Path.Combine(pluginOutput, file), Path.Combine(target, file));
        }

        foreach (var library in new[] { "MQTTnet.dll", "MQTTnet.Server.dll" })
            File.Copy(Path.Combine(AppContext.BaseDirectory, library), Path.Combine(target, library));

        // A plugin directory of the operator's own is read in place of the one next to the executable, so the Kafka
        // plugin the broker ships with is installed into it too.
        const string kafka = "kuestenlogik.surgewave.protocol.kafka";
        var shipped = Path.Combine(brokerOutput.FullName, "plugins", kafka);
        Directory.CreateDirectory(Path.Combine(pluginsDirectory, kafka));
        foreach (var file in Directory.GetFiles(shipped))
            File.Copy(file, Path.Combine(pluginsDirectory, kafka, Path.GetFileName(file)));
    }
}
