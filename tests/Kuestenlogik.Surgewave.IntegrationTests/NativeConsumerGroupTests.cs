using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Groups of <see cref="SurgewaveConsumer{TKey, TValue}"/>s against a broker, over the native protocol.
/// </summary>
public sealed class NativeConsumerGroupTests : IAsyncLifetime
{
    private const string Topic = "orders";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private SurgewaveRuntime _broker = null!;
    private SurgewaveNativeClient _client = null!;

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(StorageEngines.Memory)
            .WithAutoCreateTopics(false)
            .Build()
            .StartAsync(Cancellation);
        _client = new SurgewaveNativeClient(_broker.BootstrapServers);
        await _client.ConnectAsync(Cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _broker.DisposeAsync();
    }

    [Fact]
    public async Task TwoConsumersShareThePartitions_AndEachRecordIsReadOnce()
    {
        await _client.Topics.CreateAsync(Topic, 4, cancellationToken: Cancellation);
        var read = new ConcurrentBag<string>();

        await using var first = new Polled(_broker, read);
        await WaitUntilAsync(() => first.Assigned.Count == 4, "the first consumer has every partition");
        await SendAsync("a", 20);
        await WaitUntilAsync(() => read.Count >= 20, "the first round is read");

        await using (var second = new Polled(_broker, read))
        {
            await WaitUntilAsync(() => first.Assigned.Count == 2 && second.Assigned.Count == 2, "each consumer has half the partitions");
            Assert.Empty(first.Assigned.Intersect(second.Assigned));
            await SendAsync("b", 20);
            await WaitUntilAsync(() => read.Count >= 40, "the second round is read");
        }

        await WaitUntilAsync(() => first.Assigned.Count == 4, "the first consumer has the partitions back");
        await SendAsync("c", 20);
        await WaitUntilAsync(() => read.Count >= 60, "the third round is read");

        Assert.Equal(60, read.Count);
        Assert.Equal(60, read.Distinct().Count());
    }

    [Fact]
    public async Task AConsumerWithoutAPartitionWaitsForOne()
    {
        await _client.Topics.CreateAsync(Topic, 1, cancellationToken: Cancellation);
        var read = new ConcurrentBag<string>();

        await using var first = new Polled(_broker, read);
        await WaitUntilAsync(() => first.Assigned.Count == 1, "the first consumer has the partition");
        await using var second = new Polled(_broker, read);
        await WaitUntilAsync(() => second.Assignments > 0 && first.Assignments > 1, "the group has rebalanced");

        // One of them has the partition, and the other one goes on polling without an error.
        Assert.Equal(1, first.Assigned.Count + second.Assigned.Count);
        await Task.Delay(500, Cancellation);
        var (owner, waiting) = first.Assigned.Count == 1 ? (first, second) : (second, first);
        Assert.False(waiting.Polling.IsCompleted);

        await owner.DisposeAsync();
        await WaitUntilAsync(() => waiting.Assigned.Count == 1, "the waiting consumer has the partition");
        await SendAsync("a", 5);
        await WaitUntilAsync(() => read.Count == 5, "it reads the records");
    }

    [Fact]
    public async Task ATopicCreatedAfterTheConsumerStartedIsRead()
    {
        var read = new ConcurrentBag<string>();
        await using var consumer = new Polled(_broker, read);
        await Task.Delay(500, Cancellation);
        Assert.False(consumer.Polling.IsCompleted);

        await _client.Topics.CreateAsync(Topic, 3, cancellationToken: Cancellation);
        await WaitUntilAsync(() => consumer.Assigned.Count == 3, "the consumer has the topic's partitions");
    }

    [Fact]
    public async Task DisposeDoesNotWaitForABrokerThatDoesNotAnswer()
    {
        await _client.Topics.CreateAsync(Topic, 1, cancellationToken: Cancellation);
        await using var relay = new Relay(_broker.Port);
        var consumer = Polled.Create(relay.Address, "relayed");
        consumer.Subscribe(Topic);
        await WaitUntilAsync(async () =>
        {
            await consumer.ConsumeAsync(TimeSpan.FromMilliseconds(50), Cancellation);
            return consumer.Assignment.Count == 1;
        }, "the consumer has the partition");

        relay.Mute();
        var watch = Stopwatch.StartNew();
        await consumer.DisposeAsync().AsTask().WaitAsync(Limit, Cancellation);
        Assert.InRange(watch.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(10));
    }

    private async Task SendAsync(string prefix, int count)
    {
        var partitions = (await _client.Topics.ListAsync(Cancellation)).Single(t => t.Name == Topic).PartitionCount;
        for (var i = 0; i < count; i++)
        {
            await _client.Messaging.SendAsync(
                Topic, i % partitions, null, System.Text.Encoding.UTF8.GetBytes($"{prefix}{i}"), Cancellation);
        }
    }

    private static Task WaitUntilAsync(Func<bool> condition, string what)
        => WaitUntilAsync(() => Task.FromResult(condition()), what);

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what)
    {
        var watch = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(watch.Elapsed < Limit, $"Not within {Limit}: {what}");
            await Task.Delay(20, Cancellation);
        }
    }

    /// <summary>A consumer with a loop that polls it.</summary>
    private sealed class Polled : IAsyncDisposable
    {
        private readonly SurgewaveConsumer<string, string> _consumer;
        private readonly CancellationTokenSource _stop = new();
        private bool _disposed;

        public Polled(SurgewaveRuntime broker, ConcurrentBag<string> read)
        {
            _consumer = Create(broker.BootstrapServers, "readers");
            _consumer.PartitionsAssigned += (_, e) =>
            {
                Assigned = [.. e.Partitions];
                Assignments++;
            };
            _consumer.PartitionsRevoked += (_, _) => Assigned = [];
            _consumer.Subscribe(Topic);
            Polling = Task.Run(async () =>
            {
                while (!_stop.IsCancellationRequested)
                {
                    if (await _consumer.ConsumeAsync(TimeSpan.FromMilliseconds(100), CancellationToken.None) is { } result)
                        read.Add(result.Value!);
                }
            });
        }

        public Task Polling { get; }
        public volatile IReadOnlyList<(string Topic, int Partition)> Assigned = [];
        public int Assignments { get; private set; }

        public static SurgewaveConsumer<string, string> Create(string servers, string group) => new(o =>
        {
            o.BootstrapServers = servers;
            o.GroupId = group;
            o.HeartbeatIntervalMs = 100;
            o.AutoOffsetReset = AutoOffsetReset.Earliest;
            o.EnableAutoCommit = true;
        });

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
                return;
            _disposed = true;
            await _stop.CancelAsync();
            await Polling;
            await _consumer.DisposeAsync();
            _stop.Dispose();
        }
    }

    /// <summary>Hands the bytes of its connections on to the broker, until it falls silent.</summary>
    private sealed class Relay : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly int _port;
        private volatile bool _muted;

        public Relay(int port)
        {
            _port = port;
            _listener.Start();
            _ = AcceptAsync();
        }

        public string Address => $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public void Mute() => _muted = true;

        private async Task AcceptAsync()
        {
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    _ = ServeAsync(client);
                }
                catch (Exception) when (_stop.IsCancellationRequested)
                {
                    return;
                }
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using var _ = client;
            using var broker = new TcpClient();
            await broker.ConnectAsync(IPAddress.Loopback, _port, _stop.Token);
            await Task.WhenAny(
                CopyAsync(client.GetStream(), broker.GetStream()),
                CopyAsync(broker.GetStream(), client.GetStream()));
        }

        private async Task CopyAsync(NetworkStream from, NetworkStream to)
        {
            var buffer = new byte[64 * 1024];
            while (await from.ReadAsync(buffer, _stop.Token) is var count and > 0)
            {
                if (!_muted)
                    await to.WriteAsync(buffer.AsMemory(0, count), _stop.Token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Dispose();
            _stop.Dispose();
        }
    }
}
