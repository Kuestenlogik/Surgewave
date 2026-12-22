using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>What a Confluent client is told of record timestamps, and which it may produce (#328).</summary>
[Collection("Broker")]
[Trait("Category", TestCategories.Integration)]
public sealed class RecordTimestampTests
{
    private readonly string _topic = $"timestamps-{Guid.NewGuid():N}";

    [Fact]
    public async Task ATopicWithLogAppendTimeAnswersAndServesTheBrokersTime()
    {
        await CreateTopicAsync(("message.timestamp.type", "LogAppendTime"));
        var lastYear = DateTime.UtcNow.AddYears(-1);
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        var delivered = await ProduceAsync(lastYear);
        var consumed = Consume();

        Assert.Equal(TimestampType.LogAppendTime, delivered.Timestamp.Type);
        Assert.InRange(delivered.Timestamp.UnixTimestampMs, before, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        Assert.Equal(delivered.Timestamp, consumed.Message.Timestamp);
    }

    [Fact]
    public async Task ATopicWithCreateTimeKeepsTheProducersTime_WithinItsBounds()
    {
        await CreateTopicAsync(("message.timestamp.before.max.ms", "86400000"));
        var anHourAgo = new Timestamp(DateTime.UtcNow.AddHours(-1));

        var delivered = await ProduceAsync(anHourAgo.UtcDateTime);
        var refused = await Assert.ThrowsAsync<ProduceException<string, string>>(() => ProduceAsync(DateTime.UtcNow.AddDays(-2)));

        Assert.Equal(anHourAgo.UnixTimestampMs, delivered.Timestamp.UnixTimestampMs);
        Assert.Equal(anHourAgo.UnixTimestampMs, Consume().Message.Timestamp.UnixTimestampMs);
        Assert.Equal(ErrorCode.InvalidTimestamp, refused.Error.Code);
    }

    [Theory]
    [InlineData("message.timestamp.type", "Yesterday")]
    [InlineData("message.timestamp.after.max.ms", "-1")]
    public async Task ATopicIsNotCreatedWithAValueKafkaDoesNotTake(string config, string value)
    {
        var refused = await Assert.ThrowsAsync<CreateTopicsException>(() => CreateTopicAsync((config, value)));

        Assert.Equal(ErrorCode.InvalidConfig, Assert.Single(refused.Results).Error.Code);
    }

    private async Task CreateTopicAsync(params (string Name, string Value)[] configs)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BrokerFixture.BootstrapServers }).Build();
        await admin.CreateTopicsAsync(
            [new TopicSpecification { Name = _topic, NumPartitions = 1, ReplicationFactor = 1, Configs = configs.ToDictionary(c => c.Name, c => c.Value) }]);
    }

    private async Task<DeliveryResult<string, string>> ProduceAsync(DateTime timestamp)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = BrokerFixture.BootstrapServers }).Build();
        return await producer.ProduceAsync(
            _topic,
            new Message<string, string> { Key = "k", Value = timestamp.ToString("O", CultureInfo.InvariantCulture), Timestamp = new Timestamp(timestamp) },
            TestContext.Current.CancellationToken);
    }

    private ConsumeResult<string, string> Consume()
    {
        using var consumer = new ConsumerBuilder<string, string>(
            new ConsumerConfig { BootstrapServers = BrokerFixture.BootstrapServers, GroupId = _topic, AutoOffsetReset = AutoOffsetReset.Earliest }).Build();
        consumer.Assign(new TopicPartitionOffset(_topic, 0, Offset.Beginning));
        return consumer.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("no record within 20 s");
    }
}
