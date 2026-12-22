using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// A client that knows no partitions reads the committed records of all of them, and waits on what the log tells
/// (#335): the adapters read partition 0 alone, looked for new records ten times a second, and handed out what an
/// aborted transaction had written.
/// </summary>
public sealed class TopicReaderTests : IDisposable
{
    private const string Topic = "followed";
    private const short Transactional = 0x10;
    private const short Marker = 0x10 | 0x20;
    private const long Producer = 7;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly LogManager _logManager = TestLogManager.CreateInMemory();
    private readonly Outcomes _outcomes = new();

    public void Dispose() => _logManager.Dispose();

    [Fact]
    public async Task TheRecordsOfEveryPartitionAreRead_ThoseOfAPartitionInOrder()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(Topic, 3, cancellationToken: ct);
        foreach (var partition in (int[])[0, 1, 2, 1])
            await _logManager.AppendBatchAsync(At(partition), TestRecordBatch.Create(recordCount: 2), ct);
        var reader = new TopicReader(_logManager, Topic);

        var read = new List<(int Partition, long Offset)>();
        while (read.Count < 8)
            read.AddRange(await NextAsync(reader));

        Assert.Equal([0L, 1], read.Where(r => r.Partition == 0).Select(r => r.Offset));
        Assert.Equal([0L, 1, 2, 3], read.Where(r => r.Partition == 1).Select(r => r.Offset));
        Assert.Equal([0L, 1], read.Where(r => r.Partition == 2).Select(r => r.Offset));
    }

    [Fact]
    public async Task AWaitingReaderIsToldOfARecord_OfTheTopicAndOfAnotherPartition()
    {
        var ct = TestContext.Current.CancellationToken;
        var reader = new TopicReader(_logManager, Topic);

        // The topic does not exist yet.
        var waiting = NextAsync(reader);
        Assert.False(waiting.IsCompleted);
        await _logManager.CreateTopicAsync(Topic, 2, cancellationToken: ct);
        await _logManager.AppendBatchAsync(At(1), TestRecordBatch.Create(), ct);
        Assert.Equal([(1, 0L)], await waiting);

        waiting = NextAsync(reader);
        Assert.False(waiting.IsCompleted);
        await _logManager.AppendBatchAsync(At(0), TestRecordBatch.Create(), ct);
        Assert.Equal([(0, 0L)], await waiting);
    }

    [Fact]
    public async Task AReaderStartsWhereItIsTold_AndATopicCreatedAgainFromItsBeginning()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        await _logManager.AppendBatchAsync(At(0), TestRecordBatch.Create(recordCount: 3), ct);
        var reader = new TopicReader(_logManager, Topic, startAt: log => log.HighWatermark);

        var waiting = NextAsync(reader);
        Assert.False(waiting.IsCompleted);
        await _logManager.AppendBatchAsync(At(0), TestRecordBatch.Create(), ct);
        Assert.Equal([(0, 3L)], await waiting);

        await _logManager.DeleteTopicAsync(Topic, ct);
        await _logManager.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        await _logManager.AppendBatchAsync(At(0), TestRecordBatch.Create(), ct);
        Assert.Equal([(0, 0L)], await NextAsync(reader));
    }

    [Fact]
    public async Task TheRecordsOfAnAbortedTransactionAreReadPast()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        await AppendAsync(recordCount: 2, Transactional);
        await AppendAsync(recordCount: 1, Marker);
        _outcomes.Abort(first: 0, marker: 2);
        await AppendAsync(recordCount: 1, attributes: 0);

        Assert.Equal([(0, 3L)], await NextAsync(new TopicReader(_logManager, Topic, outcomes: _outcomes)));
    }

    [Fact]
    public async Task TheRecordsOfAnOpenTransactionAreHandedOutOnceItCommits()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        var reader = new TopicReader(_logManager, Topic, outcomes: _outcomes);
        await AppendAsync(recordCount: 1, attributes: 0);
        _outcomes.Open = 1;
        await AppendAsync(recordCount: 2, Transactional);

        Assert.Equal([(0, 0L)], await NextAsync(reader));
        var waiting = NextAsync(reader);
        // More of it, and then its marker, which is written before the outcome is known.
        await AppendAsync(recordCount: 1, Transactional);
        await AppendAsync(recordCount: 1, Marker);
        Assert.False(waiting.IsCompleted);

        _outcomes.Open = null;
        _outcomes.Notify();
        Assert.Equal([(0, 1L), (0, 2), (0, 3)], await waiting);
    }

    [Fact]
    public async Task ACancelledReadEnds()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var waiting = new TopicReader(_logManager, Topic).ReadAsync(cancellationToken: stop.Token);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(Bound, TestContext.Current.CancellationToken));
    }

    private static TopicPartition At(int partition) => new() { Topic = Topic, Partition = partition };

    private async Task AppendAsync(int recordCount, short attributes) => await _logManager.AppendBatchAsync(
        At(0), TestRecordBatch.Create(recordCount, producerId: attributes == 0 ? -1 : Producer, attributes: attributes),
        TestContext.Current.CancellationToken);

    private static async Task<List<(int Partition, long Offset)>> NextAsync(TopicReader reader)
    {
        var ct = TestContext.Current.CancellationToken;
        var (partition, records) = await reader.ReadAsync(cancellationToken: ct).WaitAsync(Bound, ct);
        return [.. records.Select(r => (partition, r.Offset))];
    }

    private sealed class Outcomes : ITransactionOutcomes
    {
        private readonly ChangeSignal _ended = new();
        private (long First, long Marker) _aborted = (-1, -1);

        public long? Open { get; set; }

        public Task Ended => _ended.Next;

        public void Notify() => _ended.Notify();

        public void Abort(long first, long marker) => _aborted = (first, marker);

        public long GetLastStableOffset(TopicPartition partition, long highWatermark) => Math.Min(Open ?? highWatermark, highWatermark);

        public bool IsBatchAborted(TopicPartition partition, long producerId, long batchBaseOffset) =>
            producerId == Producer && batchBaseOffset >= _aborted.First && batchBaseOffset < _aborted.Marker;
    }
}
