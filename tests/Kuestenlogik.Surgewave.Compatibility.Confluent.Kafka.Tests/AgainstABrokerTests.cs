using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;

namespace Kuestenlogik.Surgewave.Compatibility.Confluent.Kafka.Tests;

/// <summary>
/// The wrapper against a broker, and against none: what the builders wait for (#242), and what a consumer is told of its
/// partitions (#45).
/// </summary>
public sealed class AgainstABrokerTests : IAsyncLifetime
{
    private const string Topic = "orders";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private SurgewaveRuntime _broker = null!;

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
        => _broker = await StartAsync(0);

    public ValueTask DisposeAsync() => _broker.DisposeAsync();

    private static Task<SurgewaveRuntime> StartAsync(int port)
    {
        var builder = SurgewaveRuntime.CreateBuilder().WithStorageEngine(StorageEngines.Memory);
        if (port != 0)
            builder.WithPort(port);
        return builder.Build().StartAsync(Cancellation);
    }

    [Fact]
    public void Build_DoesNotNeedABroker()
    {
        var nowhere = $"127.0.0.1:{UnusedPort()}";
        var watch = Stopwatch.StartNew();
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = nowhere }).Build();
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = nowhere, GroupId = "g" }).Build();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = nowhere }).Build();
        consumer.Subscribe(Topic);

        Assert.InRange(watch.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(1));
        Assert.Empty(consumer.Assignment);
        Assert.Equal([Topic], consumer.Subscription);
        Assert.ThrowsAny<OperationCanceledException>(() => admin.GetMetadata(TimeSpan.FromMilliseconds(200)));
    }

    [Fact]
    public async Task ClientsBuiltBeforeTheBrokerWork_OnceItIsThere()
    {
        var port = UnusedPort();
        var servers = $"127.0.0.1:{port}";
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = servers }).Build();
        using var consumer = new ConsumerBuilder<string, string>(ConsumerConfig(servers)).Build();
        var reports = new ConcurrentQueue<DeliveryReport<string, string>>();
        consumer.Subscribe(Topic);
        for (var i = 0; i < 50; i++)
            producer.Produce(Topic, new Message<string, string> { Key = "k", Value = $"{i}" }, reports.Enqueue);
        Assert.Null(consumer.Consume(TimeSpan.FromMilliseconds(100)));
        Assert.Equal(50, producer.Flush(TimeSpan.FromMilliseconds(100)));

        await using var broker = await StartAsync(port);
        Assert.Equal(0, producer.Flush(Limit));
        Assert.All(reports, r => Assert.False(r.Error?.IsError ?? false, r.Error?.Reason));

        // In the order they were produced, and reported as well.
        var expected = Enumerable.Range(0, 50).Select(i => $"{i}").ToList();
        Assert.Equal(expected, reports.Select(r => r.Message!.Value));
        Assert.Equal(expected, Read(consumer, 50));
    }

    [Fact]
    public async Task AnUnreachableBrokerIsReportedAndNotFatal()
    {
        // Refused at once, by a port somebody listens on and hangs up.
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _ = Task.Run(async () =>
        {
            while (true)
                (await listener.AcceptTcpClientAsync(Cancellation)).Dispose();
        }, Cancellation);

        var errors = new ConcurrentQueue<Error>();
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = $"127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}",
            SurgewaveProtocol = "surgewave",
            SocketConnectionSetupTimeoutMs = 500
        }).SetErrorHandler((_, e) => errors.Enqueue(e)).Build();

        var failure = await Assert.ThrowsAsync<ProduceException<string, string>>(
            () => producer.ProduceAsync(Topic, new Message<string, string> { Value = "v" }, Cancellation).WaitAsync(TimeSpan.FromSeconds(60)));
        Assert.Equal(PersistenceStatus.NotPersisted, failure.DeliveryResult.Status);
        Assert.False(failure.Error.IsFatal, failure.Error.Reason);
        Assert.Contains(errors, e => e.Code == ErrorCode.Local_AllBrokersDown);
    }

    [Theory]
    [InlineData("surgewave")]
    [InlineData("kafka")]
    public async Task TheAssignedHandlerGetsTheRealPartitions(string protocol)
    {
        await CreateTopicAsync(3);
        var assigned = new List<TopicPartition>();
        var revoked = new List<TopicPartitionOffset>();
        var config = ConsumerConfig(_broker.BootstrapServers);
        config.SurgewaveProtocol = protocol;
        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, partitions) => assigned.AddRange(partitions))
            .SetPartitionsRevokedHandler((_, partitions) => revoked.AddRange(partitions))
            .Build();

        consumer.Subscribe(Topic);
        Assert.Empty(assigned);
        await ProduceAsync(0, "a", "b");
        Assert.Equal(["a", "b"], Read(consumer, 2));

        TopicPartition[] all = [new(Topic, 0), new(Topic, 1), new(Topic, 2)];
        Assert.Equal(all, assigned.OrderBy(p => p.Partition.Value));
        Assert.Equal(all, consumer.Assignment.OrderBy(p => p.Partition.Value));
        Assert.Equal(new Offset(2), consumer.Position(new TopicPartition(Topic, 0)));

        consumer.Unsubscribe();
        Assert.Equal(all, revoked.Select(p => p.TopicPartition).OrderBy(p => p.Partition.Value));
        Assert.Equal(new Offset(2), revoked.Single(p => p.Partition.Value == 0).Offset);
        Assert.Empty(consumer.Assignment);
    }

    [Fact]
    public async Task ASecondConsumerTakesPartitionsOver_AndTheRevokedHandlerCommits()
    {
        await CreateTopicAsync(2);
        await ProduceAsync(0, "a0", "a1");
        await ProduceAsync(1, "b0", "b1");

        using var first = new ConsumerBuilder<string, string>(ConsumerConfig(_broker.BootstrapServers))
            .SetPartitionsRevokedHandler((c, partitions) => c.Commit(partitions.Where(p => !p.Offset.IsSpecial)))
            .Build();
        first.Subscribe(Topic);
        Assert.Equal(["a0", "a1", "b0", "b1"], Read(first, 4).Order());
        Assert.NotNull(first.MemberId);

        using var second = new ConsumerBuilder<string, string>(ConsumerConfig(_broker.BootstrapServers)).Build();
        second.Subscribe(Topic);
        var watch = Stopwatch.StartNew();
        while (first.Assignment.Count != 1 || second.Assignment.Count != 1)
        {
            Assert.True(watch.Elapsed < Limit, "The partitions were not shared out.");
            Assert.Null(first.Consume(TimeSpan.FromMilliseconds(50)));
            Assert.Null(second.Consume(TimeSpan.FromMilliseconds(50)));
        }
        Assert.NotEqual(first.Assignment[0], second.Assignment[0]);

        first.Close();
        await ProduceAsync(0, "a2");
        await ProduceAsync(1, "b2");
        Assert.Equal(["a2", "b2"], Read(second, 2).Order());
    }

    [Fact]
    public async Task SeekAndAssignTakeTheBeginningAndTheEnd()
    {
        await CreateTopicAsync(1);
        await ProduceAsync(0, "a", "b");
        using var consumer = new ConsumerBuilder<string, string>(ConsumerConfig(_broker.BootstrapServers)).Build();

        consumer.Assign([new TopicPartitionOffset(Topic, 0, Offset.End)]);
        Assert.Null(consumer.Consume(TimeSpan.FromMilliseconds(300)));
        await ProduceAsync(0, "c");
        Assert.Equal(["c"], Read(consumer, 1));

        consumer.Seek(new TopicPartitionOffset(Topic, 0, Offset.Beginning));
        Assert.Equal(["a", "b", "c"], Read(consumer, 3));
    }

    private static List<string> Read(IConsumer<string, string> consumer, int count)
    {
        var values = new List<string>();
        var watch = Stopwatch.StartNew();
        while (values.Count < count)
        {
            Assert.True(watch.Elapsed < Limit, $"Read only {string.Join(", ", values)}");
            if (consumer.Consume(TimeSpan.FromMilliseconds(200)) is { } result)
                values.Add(result.Message!.Value!);
        }
        return values;
    }

    private async Task ProduceAsync(int partition, params string[] values)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _broker.BootstrapServers }).Build();
        foreach (var value in values)
            await producer.ProduceAsync(new TopicPartition(Topic, partition), new Message<string, string> { Value = value }, Cancellation);
    }

    private async Task CreateTopicAsync(int partitions)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _broker.BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = Topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
    }

    private static ConsumerConfig ConsumerConfig(string servers) => new()
    {
        BootstrapServers = servers,
        GroupId = "readers",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false
    };

    private static int UnusedPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
