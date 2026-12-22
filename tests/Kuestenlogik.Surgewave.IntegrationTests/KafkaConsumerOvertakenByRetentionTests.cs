using System.Text;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>Surgewave's own consumer over the Kafka protocol goes where its reset says when its records are gone.</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class KafkaConsumerOvertakenByRetentionTests
{
    [Theory(Timeout = 120_000)]
    [InlineData("earliest", "4")]
    [InlineData("latest", "6")]
    [InlineData("none", null)]
    public async Task ItGoesWhereTheResetSays(string reset, string? expected)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithPort(0)
            .WithStorageEngine(StorageEngines.Memory).Build().StartAsync(ct);
        await using var native = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await native.ConnectAsync(ct);
        await native.Topics.CreateAsync("events", 1, cancellationToken: ct);
        for (var i = 0; i < 6; i++)
            await native.Messaging.SendAsync("events", 0, null, Encoding.UTF8.GetBytes($"{i}"), ct);
        await native.Topics.DeleteRecordsAsync("events", 0, 4, ct);

        await using var consumer = new KafkaConsumer(new ConsumerConfig { BootstrapServers = $"127.0.0.1:{broker.Port}", AutoOffsetReset = reset });
        var partition = new TopicPartition { Topic = "events", Partition = 0 };
        consumer.Assign(partition);
        consumer.Seek(partition, 1);
        if (expected is null)
        {
            var refused = await Assert.ThrowsAsync<BrokerResponseException>(() => consumer.ConsumeAsync(TimeSpan.FromSeconds(1), ct));
            Assert.Contains("OffsetOutOfRange", refused.Message, StringComparison.Ordinal);
            return;
        }

        // The first fetch learns that the records are gone, the second one is where the reset says: at the end, there
        // is nothing yet.
        ConsumerRecord? record = null;
        var fetches = 0;
        Assert.True(await ClientDrive.UntilAsync(async () =>
        {
            record = await consumer.ConsumeAsync(TimeSpan.FromMilliseconds(200), ct);
            if (++fetches == 2 && record is null)
                await native.Messaging.SendAsync("events", 0, null, "6"u8.ToArray(), ct);
            return record is not null;
        }, TimeSpan.FromSeconds(30), ct));
        Assert.Equal(expected, Encoding.UTF8.GetString(record!.Value));
    }
}
