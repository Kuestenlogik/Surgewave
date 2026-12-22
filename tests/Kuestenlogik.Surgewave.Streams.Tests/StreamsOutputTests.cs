using System.Collections.Concurrent;
using System.Text.Json;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Streams.Changelog;
using Kuestenlogik.Surgewave.Streams.Dlq;
using Kuestenlogik.Surgewave.Streams.ExceptionHandling;
using Kuestenlogik.Surgewave.Streams.Processors;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Streams.Tests;

/// <summary>
/// What an application writes to a broker: the records of its sinks, its dead letters and its changelogs, and with
/// exactly-once processing all of it in one transaction with the offsets of the input (#44).
/// </summary>
public sealed class StreamsOutputTests : IAsyncLifetime
{
    private const string Input = "orders";
    private const string Output = "counts";
    private const string Application = "output-tests";
    private const string Changelog = Application + "-totals-changelog";
    private const int Partitions = 3;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private SurgewaveRuntime _broker = null!;
    private SurgewaveNativeClient _client = null!;

    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(StorageEngines.Memory)
            .WithAutoCreateTopics(true)
            .Build()
            .StartAsync(Cancellation);
        _client = new SurgewaveNativeClient(_broker.BootstrapServers);
        await _client.ConnectAsync(Cancellation);
        await _client.Topics.CreateAsync(Input, Partitions, cancellationToken: Cancellation);
        await _client.Topics.CreateAsync(Output, Partitions, cancellationToken: Cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _broker.DisposeAsync();
    }

    [Theory]
    [InlineData(ProcessingGuarantee.AtLeastOnce, 1)]
    [InlineData(ProcessingGuarantee.AtLeastOnce, 2)]
    [InlineData(ProcessingGuarantee.ExactlyOnce, 1)]
    [InlineData(ProcessingGuarantee.ExactlyOnce, 2)]
    public async Task ASinkWritesToItsTopic_EachKeyToOnePartition(ProcessingGuarantee guarantee, int threads)
    {
        for (var i = 0; i < 30; i++)
            await SendAsync($"customer-{i % 5}", i, partition: i % Partitions);

        await using var app = Start(Doubled(), guarantee, threads: threads);
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count >= 30, "every record has been written");

        var written = await ReadAsync(Output);
        Assert.Equal(Enumerable.Range(0, 30).Select(i => i * 2L), written.Select(r => r.Value).Order());
        Assert.All(written.GroupBy(r => r.Key), key => Assert.Single(key.Select(r => r.Partition).Distinct()));
    }

    [Fact]
    public async Task ASinkThatChoosesItsTopicWritesThere()
    {
        await SendAsync("a", 1);
        await SendAsync("b", 2);
        var builder = new StreamsBuilder();
        builder.Stream(Input, Consumed<string, long>.With(Serdes.String(), Serdes.Json<long>())).To((key, _) => $"to-{key}");

        await using var app = Start(builder.Build());
        await WaitUntilAsync(async () => (await ReadAsync("to-a")).Count > 0 && (await ReadAsync("to-b")).Count > 0, "both topics have a record");

        Assert.Equal(1, Assert.Single(await ReadAsync("to-a")).Value);
        Assert.Equal(2, Assert.Single(await ReadAsync("to-b")).Value);
    }

    [Fact]
    public async Task ASinkWithAProducedWritesInItsFormat_AndToThePartitionItsPartitionerChooses()
    {
        await SendAsync("a", 1, partition: 0);
        await SendAsync("a", 2, partition: 0);
        await SendAsync("b", 3, partition: 0);
        var format = Produced<string, long>.With(Serdes.String(), Serdes.Int64()).WithPartitioner((_, value, count) => (int)(value % count));
        var builder = new StreamsBuilder();
        var stream = builder.Stream(Input, Consumed<string, long>.With(Serdes.String(), Serdes.Json<long>()));
        stream.To(Output, format);
        await _client.Topics.CreateAsync("chosen-b", Partitions, cancellationToken: Cancellation);
        stream.Filter((key, _) => key == "b").To((key, _) => $"chosen-{key}", format);

        await using var app = Start(builder.Build());
        await WaitUntilAsync(async () =>
            (await ReadRawAsync(Output, IsolationLevel.ReadCommitted)).Count == 3
            && (await ReadRawAsync("chosen-b", IsolationLevel.ReadCommitted)).Count == 1, "both sinks have written");

        Assert.Equal(
            [(0, "b", 3L), (1, "a", 1L), (2, "a", 2L)],
            (await ReadRawAsync(Output, IsolationLevel.ReadCommitted))
                .Select(r => (r.Partition, Serdes.String().Deserialize(r.Key!), Serdes.Int64().Deserialize(r.Value))));
        var chosen = Assert.Single(await ReadRawAsync("chosen-b", IsolationLevel.ReadCommitted));
        Assert.Equal((0, 3L), (chosen.Partition, Serdes.Int64().Deserialize(chosen.Value)));
    }

    [Fact]
    public async Task APartitionTheTopicDoesNotHaveIsAnError_NotSomethingToTryAgain()
    {
        using var producer = new Runtime.StreamsProducer(
            new StreamsConfig { ApplicationId = Application, BootstrapServers = _broker.BootstrapServers }, NullLogger<Runtime.StreamsProducer>.Instance);
        producer.Send(new Runtime.OutputRecord(Output, null, [1], [1]) { Partitioner = count => count });

        var error = await Assert.ThrowsAsync<ProductionException>(
            () => producer.FlushAsync(Cancellation).WaitAsync(Limit, Cancellation));

        Assert.Equal(Output, error.Topic);
        Assert.Contains($"it chose partition {Partitions}, and the topic has {Partitions}", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExactlyOnce_OutputAndOffsetsAreVisibleWithTheCommit_AndNotBefore()
    {
        await SendAsync("a", 1);
        await SendAsync("a", 2);

        await using var app = Start(Doubled(), ProcessingGuarantee.ExactlyOnce, commitIntervalMs: 60_000);
        await WaitUntilAsync(async () => (await ReadAsync(Output, IsolationLevel.ReadUncommitted)).Count == 2, "both records are in the log");
        Assert.Empty(await ReadAsync(Output));
        Assert.Equal(-1, await CommittedAsync(0));

        app.Commit();
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 2, "the transaction is committed");
        await WaitUntilAsync(async () => await CommittedAsync(0) == 2, "the offset is committed with it");
    }

    [Fact]
    public async Task ExactlyOnce_ARecordThatFails_LeavesNothingOfItsTransaction()
    {
        await SendAsync("a", 1);
        await SendAsync("a", 2);
        await SendAsync("a", 3);

        await using (var failing = Start(
                         Doubled(value => value == 3 ? throw new InvalidOperationException("no") : value),
                         ProcessingGuarantee.ExactlyOnce, commitIntervalMs: 60_000))
        {
            await WaitUntilAsync(() => Task.FromResult(failing.State == StreamsState.Error), "the application has failed");
        }

        Assert.Empty(await ReadAsync(Output));
        Assert.Equal(-1, await CommittedAsync(0));

        await using var repaired = Start(Doubled(), ProcessingGuarantee.ExactlyOnce);
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count >= 3, "the next one has written its output");
        Assert.Equal([2L, 4, 6], (await ReadAsync(Output)).Select(r => r.Value));
    }

    [Fact]
    public async Task ExactlyOnce_ATransactionThatFails_IsDoneAgainFromTheLastCommit()
    {
        await SendAsync("a", 1);
        await using var app = Start(Totals(), ProcessingGuarantee.ExactlyOnce, commitIntervalMs: 60_000);
        await WaitUntilAsync(async () => (await ReadAsync(Output, IsolationLevel.ReadUncommitted)).Count == 1, "the first total is in the log");
        app.Commit();
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 1, "the first total is committed");

        await SendAsync("a", 10);
        await WaitUntilAsync(async () => (await ReadAsync(Output, IsolationLevel.ReadUncommitted)).Count == 2, "the second total is in the log");

        // Someone else with the application's transactional id: the broker aborts its transaction and fences it off.
        await _client.Transactions.BeginTransaction(app.Producer.TransactionalId).InitAsync(Cancellation);
        app.Commit();

        await WaitUntilAsync(async () => (await ReadAsync(Output, IsolationLevel.ReadUncommitted)).Count == 3, "the second record is processed again");
        app.Commit();
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 2, "the second total is committed");

        // The store has forgotten the first try as well: 11, not 21.
        Assert.Equal([1L, 11], (await ReadAsync(Output)).Select(r => r.Value));
        Assert.Equal([1L, 11], (await ReadAsync(Changelog)).Select(r => r.Value));
    }

    [Fact]
    public async Task ExactlyOnce_ReadsCommittedInputOnly_AndCommitsBehindTheMarkers()
    {
        var transaction = await _client.Transactions.BeginTransaction("upstream").InitAsync(Cancellation);
        await transaction.SendAsync(Input, 0, Serdes.String().Serialize("a"), Serdes.Json<long>().Serialize(1), cancellationToken: Cancellation);
        await transaction.AbortAsync(Cancellation);
        await transaction.SendAsync(Input, 0, Serdes.String().Serialize("a"), Serdes.Json<long>().Serialize(2), cancellationToken: Cancellation);
        await transaction.CommitAsync(Cancellation);

        await using var app = Start(Doubled(), ProcessingGuarantee.ExactlyOnce);

        await WaitUntilAsync(async () => await CommittedAsync(0) == 4, "the offset behind the second marker is committed");
        Assert.Equal(4, Assert.Single(await ReadAsync(Output)).Value);
    }

    [Fact]
    public async Task OffsetsOfAMemberThatIsReplacedAreRefused_AndTheNextOneWaitsForThoseThatAreNotDecided()
    {
        var member = await _client.Groups.JoinAsync(
            "group", null, "test", "consumer", 30_000, 30_000, [("range", [])], cancellationToken: Cancellation);
        await _client.Groups.SyncAsync("group", member.MemberId, member.GenerationId, [(member.MemberId, [])], Cancellation);
        var transaction = await _client.Transactions.BeginTransaction("member").InitAsync(Cancellation);

        Assert.Equal(SurgewaveErrorCode.IllegalGeneration, await SendOffsetAsync(1, member.MemberId, member.GenerationId - 1));
        Assert.Equal(SurgewaveErrorCode.UnknownMemberId, await SendOffsetAsync(2, "someone else", member.GenerationId));
        Assert.Equal(SurgewaveErrorCode.None, await SendOffsetAsync(3, member.MemberId, member.GenerationId));

        var next = _client.Groups.FetchStableOffsetAsync("group", Input, 0, Cancellation);
        await Task.Delay(200, Cancellation);
        Assert.False(next.IsCompleted);
        await transaction.CommitAsync(Cancellation);
        Assert.Equal(3, await next);

        async Task<SurgewaveErrorCode> SendOffsetAsync(long offset, string memberId, int generation)
        {
            var results = await transaction.SendOffsetsToTransactionAsync(
                "group", new() { [Input] = [(0, offset, null)] }, memberId, generation, Cancellation);
            return Assert.Single(results[Input]).ErrorCode;
        }
    }

    [Theory]
    [InlineData(ProcessingGuarantee.AtLeastOnce)]
    [InlineData(ProcessingGuarantee.ExactlyOnce)]
    public async Task ARecordThatIsSkippedGoesToTheDeadLetterQueue(ProcessingGuarantee guarantee)
    {
        await SendAsync("a", 1);
        await SendAsync("a", 2);

        await using var app = Start(
            Doubled(value => value == 1 ? throw new InvalidOperationException("no") : value), guarantee, skipAndKeep: true);
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 1, "the second record has been processed");
        List<ReceivedRecord> letters = [];
        await WaitUntilAsync(async () => (letters = await ReadRawAsync(Input + ".DLQ", IsolationLevel.ReadCommitted)).Count > 0, "the first is in the queue");

        var letter = JsonSerializer.Deserialize<DeadLetterRecord>(Assert.Single(letters).Value)!;
        Assert.Equal((Input, 0, 0L, "no"), (letter.OriginalTopic, letter.OriginalPartition, letter.OriginalOffset, letter.ExceptionMessage));
        Assert.Equal(1, Serdes.Json<long>().Deserialize(letter.Value));
    }

    [Theory]
    [InlineData(ProcessingGuarantee.AtLeastOnce)]
    [InlineData(ProcessingGuarantee.ExactlyOnce)]
    public async Task AStoreWithAChangelogIsRestoredByTheNextInstance(ProcessingGuarantee guarantee)
    {
        // One key in every partition of the input: the last change is the one that counts, wherever it is.
        await using (var first = Start(Totals(), guarantee))
        {
            foreach (var partition in new[] { 2, 0, 1 })
            {
                var before = (await ReadAsync(Output)).Count;
                await SendAsync("a", 1, partition);
                await WaitUntilAsync(async () => (await ReadAsync(Output)).Count > before, "the record has been counted");
            }

            await SendAsync("b", 5);
            await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 4, "the other key has been counted");
        }

        var changelog = await _client.Topics.DescribeAsync(Changelog, Cancellation);
        Assert.Equal(Partitions, changelog.PartitionCount);

        var listener = new RecordingListener();
        await using var second = Start(Totals(), guarantee, listener: listener);
        await SendAsync("a", 1, partition: 0);
        await SendAsync("b", 1, partition: 0);
        await WaitUntilAsync(async () => (await ReadAsync(Output)).Count == 6, "the next instance has counted");

        Assert.Equal([1L, 2, 3, 4], (await ReadAsync(Output)).Where(r => r.Key == "a").Select(r => r.Value));
        Assert.Equal([5L, 6], (await ReadAsync(Output)).Where(r => r.Key == "b").Select(r => r.Value));
        Assert.Equal(Partitions, listener.Ended.Count);
        Assert.Equal(4, listener.Ended.Sum(e => e.TotalRestored));
    }

    private static Topology Doubled(Func<long, long>? check = null)
    {
        var builder = new StreamsBuilder();
        builder.Stream(Input, Consumed<string, long>.With(Serdes.String(), Serdes.Json<long>()))
            .MapValues(value => (check?.Invoke(value) ?? value) * 2)
            .To(Output);
        return builder.Build();
    }

    private static Topology Totals()
    {
        var builder = new StreamsBuilder();
        builder.AddStateStore(new KeyValueStoreSupplier<string, long>("totals")
        {
            ChangelogConfig = ChangelogConfig.Default,
            KeySerde = Serdes.String(),
            ValueSerde = Serdes.Json<long>(),
        });
        builder.Stream(Input, Consumed<string, long>.With(Serdes.String(), Serdes.Json<long>()))
            .TransformValues(new Total(), "totals")
            .To(Output);
        return builder.Build();
    }

    private StreamsApplication Start(
        Topology topology, ProcessingGuarantee guarantee = ProcessingGuarantee.AtLeastOnce, long commitIntervalMs = 100,
        int threads = 1, bool skipAndKeep = false, IStateRestoreListener? listener = null)
    {
        var app = new StreamsApplication(
            new StreamsConfig
            {
                ApplicationId = Application,
                BootstrapServers = _broker.BootstrapServers,
                ProcessingGuarantee = guarantee,
                CommitIntervalMs = commitIntervalMs,
                NumStreamThreads = threads,
                HeartbeatIntervalMs = 100,
                PollTimeout = TimeSpan.FromMilliseconds(20),
                StateRestoreListener = listener ?? NoOpStateRestoreListener.Instance,
                ProcessingExceptionHandler = skipAndKeep ? new LogAndSkipProcessingHandler() : new LogAndFailProcessingHandler(),
                DeadLetterQueue = skipAndKeep ? new DeadLetterQueueConfig { Enabled = true } : DeadLetterQueueConfig.Disabled,
            },
            topology, NullLoggerFactory.Instance);
        app.Start();
        return app;
    }

    private Task<long> SendAsync(string key, long value, int partition = 0)
        => _client.Messaging.SendAsync(Input, partition, Serdes.String().Serialize(key), Serdes.Json<long>().Serialize(value), Cancellation);

    private Task<long> CommittedAsync(int partition) => _client.Groups.FetchOffsetAsync(Application, Input, partition, Cancellation);

    private async Task<List<(int Partition, string Key, long Value)>> ReadAsync(string topic, IsolationLevel isolation = IsolationLevel.ReadCommitted)
        => (await ReadRawAsync(topic, isolation))
            .ConvertAll(r => (r.Partition, Serdes.String().Deserialize(r.Key ?? []), Serdes.Json<long>().Deserialize(r.Value)));

    private sealed record ReceivedRecord(int Partition, byte[]? Key, byte[] Value);

    private async Task<List<ReceivedRecord>> ReadRawAsync(string topic, IsolationLevel isolation)
    {
        var records = new List<ReceivedRecord>();
        await _client.Messaging.GetEarliestOffsetAsync(topic, 0, Cancellation);
        var partitions = (await _client.Topics.DescribeAsync(topic, Cancellation)).PartitionCount;
        for (var partition = 0; partition < partitions; partition++)
        {
            for (var next = 0L; ;)
            {
                var result = await _client.Messaging.ReceiveAsync(topic, partition, next, 1024 * 1024, 0, isolation, Cancellation);
                records.AddRange(result.Messages.Select(m => new ReceivedRecord(partition, m.Key, m.Value)));
                if (result.NextOffset <= next)
                    break;
                next = result.NextOffset;
            }
        }

        return records;
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what)
    {
        var until = DateTime.UtcNow + Limit;
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < until, $"Not within {Limit}: {what}");
            await Task.Delay(20, Cancellation);
        }
    }

    private sealed class Total : IValueTransformerWithKey<string, long, long>
    {
        private IKeyValueStore<string, long> _totals = null!;

        public void Init(ProcessorContext context) => _totals = context.GetStateStore<IKeyValueStore<string, long>>("totals")!;

        public long Transform(string key, long value)
        {
            var total = _totals.Get(key) + value;
            _totals.Put(key, total);
            return total;
        }

        public void Close() { }
    }

    private sealed class RecordingListener : IStateRestoreListener
    {
        public ConcurrentBag<StateRestoreContext> Ended { get; } = [];
        public void OnRestoreStart(StateRestoreContext context) { }
        public void OnBatchRestored(StateRestoreContext context, int numRestored) { }
        public void OnRestoreEnd(StateRestoreContext context, long totalRestored) => Ended.Add(context);
    }
}
