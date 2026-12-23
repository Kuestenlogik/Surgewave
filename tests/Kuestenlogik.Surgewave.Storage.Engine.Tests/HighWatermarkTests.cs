using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// A log whose records other replicas copy is read by consumers up to what they have. Without replicas it is read to its
/// end, as before.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class HighWatermarkTests : IDisposable
{
    private const int RecordsPerBatch = 2;

    private static readonly TopicPartition Tp = new() { Topic = "watermark", Partition = 0 };

    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-watermark-").FullName;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private PartitionLog Open(long segmentBytes = 1 << 20) => new(_directory, Tp, FileLogSegmentFactory.Create(), segmentBytes);

    private IPartitionLog Open(string kind) => kind switch
    {
        "file" => Open(),
        "memory" => new PartitionLog(_directory, Tp, new MemoryLogSegmentFactory()),
        _ => new EphemeralPartitionLog(Tp, bufferBytes: 1 << 20, maxEntries: 100),
    };

    [Theory]
    [InlineData("file")]
    [InlineData("memory")]
    [InlineData("ephemeral")]
    public async Task ConsumersReadUpToWhatTheReplicasHave(string kind)
    {
        using var log = Open(kind);
        await AppendAsync(log, batches: 1);
        Assert.Equal(2, log.HighWatermark);

        log.HoldHighWatermark();
        await AppendAsync(log, batches: 3);

        Assert.Equal(8, log.NextOffset);
        Assert.Equal([0L], await ReadableAsync(log));

        log.AdvanceHighWatermark(6);
        Assert.Equal([0L, 2L, 4L], await ReadableAsync(log));

        // Never back, and never past what is written.
        log.AdvanceHighWatermark(2);
        Assert.Equal(6, log.HighWatermark);
        log.AdvanceHighWatermark(100);
        Assert.Equal(8, log.HighWatermark);

        await AppendAsync(log, batches: 1);
        Assert.Equal(8, log.HighWatermark);
        log.ReleaseHighWatermark();
        Assert.Equal(10, log.HighWatermark);
        await AppendAsync(log, batches: 1);
        Assert.Equal(12, log.HighWatermark);
    }

    [Theory]
    [InlineData("file")]
    [InlineData("ephemeral")]
    public async Task AConsumerWaitsForTheReplicas_AndAReplicaDoesNot(string kind)
    {
        using var log = Open(kind);
        log.HoldHighWatermark();
        var consumer = log.WaitForDataAsync(0, TimeSpan.FromSeconds(30), Ct);
        var replica = log.WaitForAppendAsync(0, TimeSpan.FromSeconds(30), Ct);

        await AppendAsync(log, batches: 1);

        Assert.True(await replica);
        await Task.Delay(50, Ct);
        Assert.False(consumer.IsCompleted);

        log.AdvanceHighWatermark(2);
        Assert.True(await consumer);

        // What is awaited is a record, and the high watermark is behind the last one.
        Assert.False(await log.WaitForDataAsync(2, TimeSpan.FromMilliseconds(20), Ct));
    }

    [Fact]
    public async Task WhatIsWrittenAfterACutWaitsAgain()
    {
        using var log = Open();
        await AppendAsync(log, batches: 4);
        log.Follow();
        log.HoldHighWatermark();

        log.DropFrom(4);
        await AppendAsync(log, batches: 1);

        Assert.Equal(6, log.NextOffset);
        Assert.Equal(4, log.HighWatermark);
    }

    [Fact]
    public async Task ARestartKnowsHowFarTheReplicasWere()
    {
        using (var log = Open())
        {
            log.HoldHighWatermark();
            await AppendAsync(log, batches: 4);
            log.AdvanceHighWatermark(4);
        }

        using var opened = Open();
        opened.Lead(3);
        opened.HoldHighWatermark();

        Assert.Equal(8, opened.NextOffset);
        Assert.Equal(4, opened.HighWatermark);

        // The consumers may have read more by the leader before this one.
        Assert.False(opened.IsHighWatermarkKnown);
        opened.AdvanceHighWatermark(8);
        Assert.True(opened.IsHighWatermarkKnown);
    }

    [Fact]
    public async Task ARestartWithoutReplicasReadsToTheEnd()
    {
        using (var log = Open())
        {
            log.HoldHighWatermark();
            await AppendAsync(log, batches: 4);
            log.AdvanceHighWatermark(4);
        }

        using var opened = Open();
        opened.Lead(3);
        opened.ReleaseHighWatermark();

        Assert.Equal(8, opened.HighWatermark);
        Assert.True(opened.IsHighWatermarkKnown);
    }

    [Fact]
    public async Task ALogOfAnEarlierVersionIsHeldAtItsEnd()
    {
        using (var log = Open())
            await AppendAsync(log, batches: 4);

        using var opened = Open();
        opened.HoldHighWatermark();

        Assert.Equal(8, opened.HighWatermark);
    }

    [Fact]
    public async Task ATimeIsLookedUpAmongWhatConsumersMayRead()
    {
        using var log = Open();
        log.HoldHighWatermark();
        await AppendAsync(log, batches: 2);

        Assert.Null(log.FindOffsetByTimestamp(0));
        log.AdvanceHighWatermark(4);
        Assert.Equal(0, log.FindOffsetByTimestamp(0));
    }

    [Fact]
    public async Task NothingIsDeletedThatAReplicaIsStillToGet()
    {
        using var log = Open(segmentBytes: 400);
        log.Lead(1);
        log.HoldHighWatermark();
        await AppendAsync(log, batches: 12);
        log.AdvanceHighWatermark(8);
        var before = log.Segments.Count;
        Assert.True(before > 3);

        log.ApplyRetentionPolicy(new RetentionPolicy { RetentionBytes = 1, MinSegmentsToKeep = 1 });
        Assert.InRange(log.LogStartOffset, 0, 8);
        Assert.InRange(log.Segments.Count, 2, before);

        Assert.Equal(8, log.DeleteRecordsToOffset(12));
        Assert.Equal(8, log.DeleteRecordsToOffset(-1));

        log.AdvanceHighWatermark(24);
        Assert.Equal(24, log.DeleteRecordsToOffset(-1));
    }

    private static async Task AppendAsync(IPartitionLog log, int batches)
    {
        for (var i = 0; i < batches; i++)
            await log.AppendBatchAsync(TestRecordBatch.Create(0, RecordsPerBatch, valueSize: 50), Ct);
    }

    // By each of the ways a consumer is read for, which agree.
    private static async Task<List<long>> ReadableAsync(IPartitionLog log)
    {
        List<long> batches = [.. (await log.ReadReplicatedBatchesAsync(0, cancellationToken: Ct)).Select(b => BinaryPrimitives.ReadInt64BigEndian(b))];

        var (data, starts) = await log.ReadReplicatedBatchesContiguousAsync(0, cancellationToken: Ct);
        Assert.Equal(batches, starts.Select(s => BinaryPrimitives.ReadInt64BigEndian(data.Span[s..])));
        using var read = await log.ReadReplicatedAsync(0, cancellationToken: Ct);
        Assert.Equal(batches, read.BatchOffsets.Select(s => BinaryPrimitives.ReadInt64BigEndian(read.Data.Span[s..])));
        Assert.Equal(data.Length, read.Data.Length);
        var committed = await LogRecords.ReadCommittedAsync(log, 0, 1 << 20, outcomes: null, Ct);
        Assert.Equal(log.HighWatermark, committed.NextOffset);
        return batches;
    }
}
