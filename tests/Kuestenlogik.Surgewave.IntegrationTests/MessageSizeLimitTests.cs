using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// How large a produced message may be, and that one that was taken reaches a consumer who asked for less (#303).
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class MessageSizeLimitTests
{
    private const string Bounded = "bounded";
    private const string Wide = "wide";

    private static readonly string Large = new('x', 5_000);

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(StorageEngines.Memory)]
    [InlineData(StorageEngines.File)]
    public async Task AKafkaClientIsRefusedAboveTheBrokersLimit_AndServedWhereTheTopicTakesMore(string storageEngine)
    {
        await using var broker = await StartAsync(storageEngine);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = broker.BootstrapServers }).Build();

        var refused = await Assert.ThrowsAsync<ProduceException<Null, string>>(
            () => producer.ProduceAsync(Bounded, new Message<Null, string> { Value = Large }, Cancellation));
        Assert.Equal(ErrorCode.MsgSizeTooLarge, refused.Error.Code);
        await producer.ProduceAsync(Bounded, new Message<Null, string> { Value = "small" }, Cancellation);

        await producer.ProduceAsync(Wide, new Message<Null, string> { Value = Large }, Cancellation);
        await producer.ProduceAsync(Wide, new Message<Null, string> { Value = "next" }, Cancellation);

        using var consumer = new ConsumerBuilder<Null, string>(new ConsumerConfig
        {
            BootstrapServers = broker.BootstrapServers,
            GroupId = "small-fetches",
            MaxPartitionFetchBytes = 1_000,
        }).Build();
        consumer.Assign(new TopicPartitionOffset(Wide, 0, Offset.Beginning));
        Assert.Equal(Large, consumer.Consume(TimeSpan.FromSeconds(20))?.Message.Value);
        Assert.Equal("next", consumer.Consume(TimeSpan.FromSeconds(20))?.Message.Value);
    }

    [Theory]
    [InlineData(StorageEngines.Memory)]
    [InlineData(StorageEngines.File)]
    public async Task ANativeClientIsRefusedAboveTheBrokersLimit_AndServedWhereTheTopicTakesMore(string storageEngine)
    {
        await using var broker = await StartAsync(storageEngine);
        await using var client = new SurgewaveNativeClient(broker.BootstrapServers);
        await client.ConnectAsync(Cancellation);
        var large = new byte[5_000];

        var refused = await Assert.ThrowsAnyAsync<Exception>(() => client.Messaging.SendAsync(Bounded, 0, null, large, Cancellation));
        Assert.Contains(nameof(SurgewaveErrorCode.MessageTooLarge), refused.ToString(), StringComparison.Ordinal);

        await client.Messaging.SendAsync(Wide, 0, null, large, Cancellation);
        var received = await client.Messaging.ReceiveAsync(Wide, 0, 0, 1_000, 0, Client.Consumer.IsolationLevel.ReadUncommitted, Cancellation);
        Assert.Equal(large, Assert.Single(received.Messages).Value.ToArray());
    }

    [Fact]
    public async Task TheConfigsNameTheLimit()
    {
        await using var broker = await StartAsync(StorageEngines.Memory);
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();

        var described = await admin.DescribeConfigsAsync(
        [
            new ConfigResource { Type = ResourceType.Topic, Name = Bounded },
            new ConfigResource { Type = ResourceType.Topic, Name = Wide },
            new ConfigResource { Type = ResourceType.Broker, Name = "0" },
        ]);

        Assert.Equal("2000", described[0].Entries["max.message.bytes"].Value);
        Assert.Equal("10000", described[1].Entries["max.message.bytes"].Value);
        Assert.Equal("2000", described[2].Entries["message.max.bytes"].Value);
    }

    private static async Task<SurgewaveRuntime> StartAsync(string storageEngine)
    {
        var broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(storageEngine)
            .WithAutoCreateTopics(false)
            .WithMessageMaxBytes(2_000)
            .Build()
            .StartAsync(Cancellation);
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
        await admin.CreateTopicsAsync(
        [
            new TopicSpecification { Name = Bounded, NumPartitions = 1, ReplicationFactor = 1 },
            new TopicSpecification { Name = Wide, NumPartitions = 1, ReplicationFactor = 1, Configs = new() { ["max.message.bytes"] = "10000" } },
        ]);
        return broker;
    }
}
