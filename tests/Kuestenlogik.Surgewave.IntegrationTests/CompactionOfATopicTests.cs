using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// The compaction of one topic, as the client and the CLI ask for it. The broker read how many topics a request named and
/// compacted every one all the same, and answered in a form that the client could not read.
/// </summary>
public sealed class CompactionOfATopicTests
{
    [Fact(Timeout = 60_000)]
    public async Task OnlyTheTopicNamedIsCompacted_AndAnUnknownOneIsRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await SurgewaveRuntime.CreateBuilder().Build().StartAsync(ct);
        await using var client = new SurgewaveNativeClient(broker.BootstrapServers);
        await client.ConnectAsync(ct);
        foreach (var topic in new[] { "prices", "stock" })
        {
            // A segment for every few records: the one that is written to is never compacted.
            await client.Topics.Create(topic).WithPartitions(1)
                .WithConfig("cleanup.policy", "compact").WithConfig("segment.bytes", "300").ExecuteAsync(ct);
            for (var i = 0; i < 20; i++)
                await client.Messaging.SendAsync(topic, 0, "a-key", $"value-{i}", ct);
        }

        var refused = await Assert.ThrowsAsync<SurgewaveProtocolException>(
            () => client.Cluster.TriggerLogCompactionAsync(["prices", "no-such-topic"], ct));
        Assert.Equal(SurgewaveErrorCode.TopicNotFound, refused.ErrorCode);
        Assert.Equal(20, await CountAsync("prices"));

        var result = await client.Cluster.TriggerLogCompactionAsync(["prices"], ct);

        Assert.True(result.RecordsRemoved > 0, $"{result}");
        Assert.Equal(20 - result.RecordsRemoved, await CountAsync("prices"));
        Assert.Equal(20, await CountAsync("stock"));

        await client.Cluster.TriggerLogCompactionAsync(ct);
        Assert.True(await CountAsync("stock") < 20);
        Assert.Equal(["prices", "stock"], (await client.Cluster.GetCompactionStatusAsync(ct)).Select(t => t.Topic)
            .Where(t => !t.StartsWith("__", StringComparison.Ordinal)).Order());

        async Task<int> CountAsync(string topic)
        {
            var count = 0;
            for (long next = 0; next < 20;)
            {
                var read = (await client.Messaging.ReceiveAsync(topic, 0, next, cancellationToken: ct)).Messages;
                Assert.NotEmpty(read);
                count += read.Count;
                next = read[^1].Offset + 1;
            }

            return count;
        }
    }
}
