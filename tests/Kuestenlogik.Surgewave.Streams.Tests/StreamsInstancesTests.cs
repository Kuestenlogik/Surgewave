using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Streams.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Streams.Tests;

/// <summary>
/// Several instances of one application against a broker: they share the partitions of its topics out (#42).
/// </summary>
public sealed class StreamsInstancesTests : IAsyncLifetime
{
    private const string Topic = "orders";
    private const int Partitions = 4;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private SurgewaveRuntime _broker = null!;
    private SurgewaveNativeClient _client = null!;
    private int _sent;

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(StorageEngines.Memory)
            .Build()
            .StartAsync(Cancellation);
        _client = new SurgewaveNativeClient(_broker.BootstrapServers);
        await _client.ConnectAsync(Cancellation);
        await _client.Topics.CreateAsync(Topic, Partitions, cancellationToken: Cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _broker.DisposeAsync();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ASecondInstanceTakesHalfThePartitions_AndGivesThemBackWhenItCloses(int threads)
    {
        await using var first = new Instance(_broker, threads);
        await WaitUntilAsync(() => first.Owned.Count == Partitions, "the first instance has every partition");
        await SendAsync();
        await WaitUntilAsync(() => first.Seen.Count == _sent, "the first instance has read the first round");

        await using (var second = new Instance(_broker, threads))
        {
            await WaitUntilAsync(() => first.Owned.Count == 2 && second.Owned.Count == 2, "each instance has half the partitions");
            Assert.Empty(first.Owned.Intersect(second.Owned));

            await SendAsync();
            await WaitUntilAsync(() => first.Seen.Count + second.Seen.Count >= _sent, "both have read the second round");
            Assert.All(second.Seen, value => Assert.DoesNotContain(value, first.Seen));
            Assert.NotEmpty(second.Seen);

            await second.App.CloseAsync();
            await WaitUntilAsync(() => first.Owned.Count == Partitions, "the first instance has the partitions back");
            await SendAsync();
            await WaitUntilAsync(() => first.Seen.Count + second.Seen.Count >= _sent, "the first instance has read the third round");

            // Nothing was lost on the way, and nothing processed twice: both committed before they handed over.
            Assert.Equal(Enumerable.Range(0, _sent), first.Seen.Concat(second.Seen).Order());
        }
    }

    [Fact]
    public async Task AnInstanceStartedAgainGoesOnWhereItStopped()
    {
        await using (var first = new Instance(_broker))
        {
            await SendAsync();
            await WaitUntilAsync(() => first.Seen.Count == _sent, "the instance has read the first round");
        }

        var before = _sent;
        await SendAsync();
        await using var second = new Instance(_broker);
        await WaitUntilAsync(() => second.Seen.Count >= _sent - before, "the instance has read the second round");
        Assert.Equal(Enumerable.Range(before, _sent - before), second.Seen.Order());
    }

    [Fact]
    public async Task ATopicWithMorePartitions_TheInstancesReadThemToo()
    {
        await using var first = new Instance(_broker, topic: "later");
        await WaitUntilAsync(() => first.Owned.Count > 0, "the instance has the topic it asked for");
        var before = first.Owned.Count;

        await _client.Topics.DeleteAsync("later", Cancellation);
        await _client.Topics.CreateAsync("later", before + 2, cancellationToken: Cancellation);

        // The leader of the group looks at the topics every 30 seconds only, and joins again at once when it is told.
        first.App.Consumer.Subscribe(["later"]);
        await WaitUntilAsync(() => first.Owned.Count == before + 2, "the instance has the new partitions");
    }

    [Fact]
    public async Task ATopicCreatedAfterTheInstancesStartedIsSharedOut()
    {
        await using var broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(StorageEngines.Memory)
            .WithAutoCreateTopics(false)
            .Build()
            .StartAsync(Cancellation);
        await using var first = new Instance(broker);
        await using var second = new Instance(broker);
        await Task.Delay(500, Cancellation);
        Assert.Empty(first.Owned);

        await using var client = new SurgewaveNativeClient(broker.BootstrapServers);
        await client.ConnectAsync(Cancellation);
        await client.Topics.CreateAsync(Topic, 4, cancellationToken: Cancellation);
        await WaitUntilAsync(() => first.Owned.Count == 2 && second.Owned.Count == 2, "each instance has half the partitions");
    }

    private async Task SendAsync()
    {
        for (var i = 0; i < Partitions * 5; i++)
        {
            await _client.Messaging.SendAsync(
                Topic, i % Partitions, Serdes.Int32().Serialize(_sent), Serdes.Int32().Serialize(_sent), Cancellation);
            _sent++;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string what)
    {
        var until = DateTime.UtcNow + Limit;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < until, $"Not within {Limit}: {what}");
            await Task.Delay(20, Cancellation);
        }
    }

    private sealed class Instance : IAsyncDisposable
    {
        public Instance(SurgewaveRuntime broker, int threads = 1, string topic = Topic)
        {
            var builder = new StreamsBuilder();
            builder.Stream(topic, Consumed<int, int>.With(Serdes.Int32(), Serdes.Int32())).Peek((_, value) => Seen.Add(value));
            App = new StreamsApplication(
                new StreamsConfig
                {
                    ApplicationId = "instances",
                    BootstrapServers = broker.BootstrapServers,
                    NumStreamThreads = threads,
                    HeartbeatIntervalMs = 100
                },
                builder.Build(), NullLoggerFactory.Instance);
            App.Start();
        }

        public StreamsApplication App { get; }
        public ConcurrentBag<int> Seen { get; } = [];
        public IReadOnlyCollection<TopicPartition> Owned => App.Consumer.Assignment;

        public ValueTask DisposeAsync() => App.DisposeAsync();
    }
}
