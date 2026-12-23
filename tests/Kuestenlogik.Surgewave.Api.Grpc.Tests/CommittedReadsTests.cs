using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using CoreTopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>
/// What a gRPC consumer is handed of a log: each record once, from the offset it asks for on, and none of a transaction that
/// is open or was aborted. A batch was handed out whole and again and again where the answer did not hold all of it.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class CommittedReadsTests : IAsyncLifetime
{
    private static readonly CoreTopicPartition Orders = new() { Topic = "orders", Partition = 0 };

    private readonly LogManager _logs = new(Path.Combine(Path.GetTempPath(), $"surgewave-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory(), persistTopicsToFile: false);
    private readonly Outcomes _outcomes = new();
    private readonly ConsumerServiceImpl _service;

    public CommittedReadsTests() => _service = new ConsumerServiceImpl(_logs, outcomes: _outcomes);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Two batches of five records: 0 to 4, and 5 to 9.</summary>
    public async ValueTask InitializeAsync()
    {
        await _logs.CreateTopicAsync("orders", 1, cancellationToken: Ct);
        for (var batch = 0; batch < 2; batch++)
            await _logs.AppendBatchAsync(Orders, TestRecordBatch.Create(5, producerId: 7, producerEpoch: 0, baseSequence: batch * 5, attributes: 0x10), Ct);
    }

    public ValueTask DisposeAsync()
    {
        _logs.Dispose();
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task AFetchStartsAtItsOffset_AndSaysWhereToGoOn()
    {
        var fetched = await FetchAsync(3);

        Assert.Equal([3, 4, 5, 6, 7, 8, 9], fetched.Records.Select(r => r.Offset));
        Assert.Equal(10, fetched.NextOffset);
    }

    [Fact]
    public async Task ATransactionThatIsOpen_IsNotReadYet()
    {
        _outcomes.Stable = 5;
        Assert.Equal([0, 1, 2, 3, 4], (await FetchAsync(0)).Records.Select(r => r.Offset));
        var waiting = await FetchAsync(5);
        Assert.Empty(waiting.Records);
        Assert.Equal(5, waiting.NextOffset);
    }

    [Fact]
    public async Task ATransactionThatWasAborted_IsPassedOver()
    {
        _outcomes.Aborted = 0;
        var fetched = await FetchAsync(0);
        Assert.Equal([5, 6, 7, 8, 9], fetched.Records.Select(r => r.Offset));

        _outcomes.Aborted = 5;
        Assert.Equal(10, (await FetchAsync(5)).NextOffset);
    }

    [Fact(Timeout = 30_000)]
    public async Task ConsumeHandsOutEachRecordOnce_InAnswersSmallerThanABatch()
    {
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var answers = new Answers(10, ends);

        await _service.Consume(new ConsumeRequest { Topic = "orders", Offset = -2, MaxRecords = 3 }, answers, new TestServerCallContext(ends.Token));

        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), answers.Offsets);
    }

    [Fact(Timeout = 30_000)]
    public async Task AStreamGoesOn_WhateverIsAcknowledged()
    {
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var answers = new Answers(10, ends);
        // An acknowledgement of what came first does not send again what came after it.
        var controls = new Controls([
            new() { Type = ConsumeStreamControl.Types.ControlType.Start, Topic = "orders", Offset = 0, MaxRecords = 3 },
            new() { Type = ConsumeStreamControl.Types.ControlType.Ack, Offset = 0 },
        ], answers);

        await _service.ConsumeStream(controls, answers, new TestServerCallContext(ends.Token));

        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), answers.Offsets);
    }

    private async Task<PartitionFetchResult> FetchAsync(long offset)
    {
        var request = new FetchRequest { Partitions = { new TopicPartitionOffset { Topic = "orders", Offset = offset } } };
        return Assert.Single((await _service.Fetch(request, new TestServerCallContext(Ct))).Results);
    }

    private sealed class Outcomes : ITransactionOutcomes
    {
        public long Stable { get; set; } = long.MaxValue;
        public long Aborted { get; set; } = -1;
        public Task Ended => Task.CompletedTask;

        public long GetLastStableOffset(CoreTopicPartition partition, long highWatermark) => Math.Min(Stable, highWatermark);
        public bool IsBatchAborted(CoreTopicPartition partition, long producerId, long batchBaseOffset) => batchBaseOffset == Aborted;
    }

    /// <summary>Takes answers until it has as many records as it waits for, and some time more for one too many.</summary>
    private sealed class Answers(int records, CancellationTokenSource ends) : IServerStreamWriter<ConsumeResponse>
    {
        public List<long> Offsets { get; } = [];
        public TaskCompletionSource First { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(ConsumeResponse message)
        {
            Offsets.AddRange(message.Records.Select(r => r.Offset));
            if (Offsets.Count >= 6)
                First.TrySetResult();
            if (Offsets.Count >= records)
                ends.CancelAfter(300);
            return Task.CompletedTask;
        }

        public Task WriteAsync(ConsumeResponse message, CancellationToken cancellationToken) => WriteAsync(message);
    }

    /// <summary>Says the first at once and the others once two answers have been given.</summary>
    private sealed class Controls(ConsumeStreamControl[] controls, Answers answers) : IAsyncStreamReader<ConsumeStreamControl>
    {
        private int _next = -1;

        public ConsumeStreamControl Current => controls[_next];

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (++_next > 0)
                await answers.First.Task.WaitAsync(cancellationToken);
            return _next < controls.Length;
        }
    }
}
