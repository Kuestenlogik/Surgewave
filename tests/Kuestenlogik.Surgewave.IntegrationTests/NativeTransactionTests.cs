using Confluent.Kafka;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Operations.Transactions;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;
using CompressionType = Confluent.Kafka.CompressionType;
using IsolationLevel = Kuestenlogik.Surgewave.Client.Consumer.IsolationLevel;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Records written in transactions over the native protocol, and what a native consumer gets of them (#44).
/// </summary>
public sealed class NativeTransactionTests : IAsyncLifetime
{
    private const string Topic = "payments";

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
        await _client.Topics.CreateAsync(Topic, 1, cancellationToken: Cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _broker.DisposeAsync();
    }

    [Fact]
    public async Task CommittedRecordsAreRead_AbortedOnesAreNot_AndMarkersNever()
    {
        var transaction = await BeginAsync("tx");
        await SendAsync(transaction, "aborted");
        Assert.Equal(SurgewaveErrorCode.None, await transaction.AbortAsync(Cancellation));
        await SendAsync(transaction, "committed");
        Assert.Equal(SurgewaveErrorCode.None, await transaction.CommitAsync(Cancellation));
        await _client.Messaging.SendAsync(Topic, 0, null, "plain"u8.ToArray(), Cancellation);

        Assert.Equal(["committed", "plain"], await ReadAsync(IsolationLevel.ReadCommitted));
        Assert.Equal(["aborted", "committed", "plain"], await ReadAsync(IsolationLevel.ReadUncommitted));
    }

    [Fact]
    public async Task AFetchThatFindsOnlyAbortedRecords_GoesOnBehindTheirMarker()
    {
        var transaction = await BeginAsync("tx");
        await SendAsync(transaction, "aborted");
        await transaction.AbortAsync(Cancellation);

        var result = await ReceiveAsync(0, IsolationLevel.ReadCommitted, maxWaitMs: 0);

        Assert.Empty(result.Messages);
        Assert.Equal(2, result.NextOffset); // the record and the marker
        Assert.Equal(2, result.HighWatermark);
    }

    [Fact]
    public async Task ARunningTransactionHoldsBackWhatFollows_UntilItIsCommitted()
    {
        var transaction = await BeginAsync("tx");
        await _client.Messaging.SendAsync(Topic, 0, null, "before"u8.ToArray(), Cancellation);
        await SendAsync(transaction, "in it");
        await _client.Messaging.SendAsync(Topic, 0, null, "after"u8.ToArray(), Cancellation);

        var held = await ReceiveAsync(0, IsolationLevel.ReadCommitted, maxWaitMs: 0);
        Assert.Equal(["before"], Values(held));
        Assert.Equal(1, held.NextOffset);

        await using var reader = new SurgewaveNativeClient(_broker.BootstrapServers);
        await reader.ConnectAsync(Cancellation);
        var waiting = reader.Messaging.ReceiveAsync(Topic, 0, 1, 1 << 20, 20_000, IsolationLevel.ReadCommitted, Cancellation);
        await Task.Delay(200, Cancellation);
        Assert.False(waiting.IsCompleted);

        await transaction.CommitAsync(Cancellation);
        Assert.Equal(["in it", "after"], Values(await waiting));
    }

    [Fact]
    public async Task TheConsumerReadsCommittedRecordsOnly_WhenAskedTo_AndSkipsNoneWhileOneIsHeldBack()
    {
        await using var consumer = new SurgewaveConsumer<string, string>(new SurgewaveConsumerOptions<string, string>
        {
            BootstrapServers = _broker.BootstrapServers,
            GroupId = "readers",
            IsolationLevel = IsolationLevel.ReadCommitted,
            AutoOffsetReset = Client.Consumer.AutoOffsetReset.Earliest,
        });
        consumer.Subscribe(Topic);

        var aborted = await BeginAsync("aborted");
        await SendAsync(aborted, "aborted");
        await aborted.AbortAsync(Cancellation);
        var running = await BeginAsync("running");
        await SendAsync(running, "1");
        await _client.Messaging.SendAsync(Topic, 0, null, "2"u8.ToArray(), Cancellation);

        for (var i = 0; i < 5; i++)
            Assert.Null(await consumer.ConsumeAsync(TimeSpan.FromMilliseconds(100), Cancellation));

        await running.CommitAsync(Cancellation);
        var read = new List<string?>();
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(Cancellation);
        limit.CancelAfter(TimeSpan.FromSeconds(20));
        while (read.Count < 2)
        {
            if (await consumer.ConsumeAsync(TimeSpan.FromMilliseconds(500), limit.Token) is { } record)
                read.Add(record.Value);
        }

        Assert.Equal(["1", "2"], read);
    }

    [Fact]
    public async Task AProducerThatWasReplaced_WritesNothingMore()
    {
        var old = await BeginAsync("tx");
        await SendAsync(old, "old");
        var successor = await BeginAsync("tx");

        await Assert.ThrowsAsync<ProtocolException>(() => SendAsync(old, "zombie"));
        await SendAsync(successor, "new");
        await successor.CommitAsync(Cancellation);

        Assert.Equal(["new"], await ReadAsync(IsolationLevel.ReadCommitted));
        Assert.DoesNotContain("zombie", await ReadAsync(IsolationLevel.ReadUncommitted));
    }

    [Fact]
    public async Task OffsetsAreCommittedWithTheRecords()
    {
        var transaction = await BeginAsync("tx");
        await SendAsync(transaction, "result");
        await transaction.SendOffsetsToTransactionAsync("group", new Dictionary<string, List<(int, long, string?)>> { [Topic] = [(0, 7, null)] }, Cancellation);
        Assert.Equal(-1, await _client.Groups.FetchOffsetAsync("group", Topic, 0, Cancellation));

        await transaction.CommitAsync(Cancellation);

        Assert.Equal(7, await _client.Groups.FetchOffsetAsync("group", Topic, 0, Cancellation));
    }

    [Fact]
    public async Task ASubscriptionPassesTheMarkers()
    {
        var transaction = await BeginAsync("tx");
        await SendAsync(transaction, "1");
        await transaction.CommitAsync(Cancellation);
        await SendAsync(transaction, "2");
        await transaction.CommitAsync(Cancellation);

        await using var subscriber = await _client.Messaging.SubscribeAsync(Topic, [0], startOffset: 0, cancellationToken: Cancellation);
        var read = new List<string>();
        await foreach (var message in subscriber.Records.WithCancellation(Cancellation))
        {
            read.Add(message.ValueString);
            if (read.Count == 1)
                await _client.Messaging.SendAsync(Topic, 0, null, "3"u8.ToArray(), Cancellation);
            if (read.Count == 3)
                break;
        }

        Assert.Equal(["1", "2", "3"], read);
    }

    /// <summary>
    /// The client did not read the header block that the broker writes after each message of a push, and gave the whole
    /// frame up at the second message.
    /// </summary>
    [Fact]
    public async Task ASubscriptionGetsEveryMessageOfABatch_WithItsHeaders()
    {
        await _client.Messaging.SendBatchAsync(Topic, 0,
        [
            ("a"u8.ToArray(), "1"u8.ToArray(), new Dictionary<string, byte[]> { ["n"] = [1] }),
            (null, "2"u8.ToArray(), null),
            ("c"u8.ToArray(), "3"u8.ToArray(), new Dictionary<string, byte[]> { ["n"] = [3] }),
        ], Cancellation);

        await using var subscriber = await _client.Messaging.SubscribeAsync(Topic, [0], startOffset: 0, cancellationToken: Cancellation);
        var read = await subscriber.Records.Take(3).ToListAsync(Cancellation);

        Assert.Equal(["1", "2", "3"], read.Select(m => m.ValueString));
        Assert.Equal([1], read[0].Headers!["n"]);
        Assert.Null(read[1].Headers);
        Assert.Equal([3], read[2].Headers!["n"]);
    }

    /// <summary>
    /// The headers of a compressed batch were left out of the answer without a word, and the client took the next
    /// record's bytes for them.
    /// </summary>
    [Theory]
    [InlineData(CompressionType.Gzip)]
    [InlineData(CompressionType.Lz4)]
    [InlineData(CompressionType.None)]
    public async Task ABatchOfAKafkaProducerIsReadWithItsHeaders(CompressionType compression)
    {
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _broker.BootstrapServers,
            CompressionType = compression,
            LingerMs = 200,
        }).Build())
        {
            for (var i = 0; i < 3; i++)
            {
                producer.Produce(Topic, new Message<string, string>
                {
                    Key = $"k{i}",
                    Value = new string((char)('a' + i), 500),
                    Headers = [new Header("n", [(byte)i]), new Header("empty", null)],
                });
            }
            producer.Flush(TimeSpan.FromSeconds(10));
        }

        var messages = (await ReceiveAsync(0, IsolationLevel.ReadUncommitted, maxWaitMs: 0)).Messages;

        Assert.Equal(["k0", "k1", "k2"], messages.Select(m => m.KeyString));
        Assert.Equal([new string('a', 500), new string('b', 500), new string('c', 500)], messages.Select(m => m.ValueString));
        Assert.Equal([[0], [1], [2]], messages.Select(m => m.Headers!["n"]));
    }

    private async Task<TransactionBuilder> BeginAsync(string id)
        => await _client.Transactions.BeginTransaction(id).InitAsync(Cancellation);

    private static Task SendAsync(TransactionBuilder transaction, string value)
        => transaction.SendAsync(Topic, 0, null, System.Text.Encoding.UTF8.GetBytes(value), cancellationToken: Cancellation);

    private Task<ReceiveResult> ReceiveAsync(long offset, IsolationLevel isolationLevel, int maxWaitMs)
        => _client.Messaging.ReceiveAsync(Topic, 0, offset, 1 << 20, maxWaitMs, isolationLevel, Cancellation);

    private async Task<List<string>> ReadAsync(IsolationLevel isolationLevel)
    {
        var read = new List<string>();
        for (var offset = 0L; ;)
        {
            var result = await ReceiveAsync(offset, isolationLevel, maxWaitMs: 0);
            read.AddRange(Values(result));
            if (result.NextOffset == offset)
                return read;
            offset = result.NextOffset;
        }
    }

    private static IEnumerable<string> Values(ReceiveResult result) => result.Messages.Select(m => m.ValueString);
}
