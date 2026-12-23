using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// A log drops the records its leader does not have (KIP-101): what was before them stays readable, what is appended
/// next takes their offsets, and none of it is different after a restart.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class DropFromTests : IDisposable
{
    private static readonly TopicPartition Tp = new() { Topic = "drop", Partition = 0 };

    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-drop-").FullName;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    public static TheoryData<string, long> Engines()
    {
        var data = new TheoryData<string, long>();
        foreach (var engine in new[] { "file", "file-without-mmap", "memory", "zero-copy-memory" })
        {
            data.Add(engine, 1 << 20);
            data.Add(engine, 400);
        }

        return data;
    }

    private static ILogSegmentFactory Factory(string engine) => engine switch
    {
        "file" => FileLogSegmentFactory.Create(),
        "file-without-mmap" => FileLogSegmentFactory.Create(useMmap: false),
        "memory" => new MemoryLogSegmentFactory(),
        _ => ZeroCopyMemoryLogSegmentFactory.Create(),
    };

    private PartitionLog Open(string engine, long segmentBytes) => new(_directory, Tp, Factory(engine), segmentBytes);

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task WhatWasBeforeStays_AndTheOffsetsAreGivenAgain(string engine, long segmentBytes)
    {
        using var log = Open(engine, segmentBytes);
        var written = await AppendAsync(log, 10);

        Assert.Equal(12, log.DropFrom(12));

        Assert.Equal(12, log.NextOffset);
        Assert.Equal(12, log.HighWatermark);
        Assert.Equal(written.Take(6), await ReadAsync(log));
        var again = await AppendAsync(log, 4);
        Assert.Equal(20, log.NextOffset);
        Assert.Equal(written.Take(6).Concat(again), await ReadAsync(log));
    }

    [Theory]
    [InlineData("file", 1 << 20)]
    [InlineData("file", 400)]
    public async Task ARestartFindsTheSame(string engine, long segmentBytes)
    {
        List<string> expected;
        using (var log = Open(engine, segmentBytes))
        {
            var written = await AppendAsync(log, 10);
            log.DropFrom(6);
            expected = [.. written.Take(3), .. await AppendAsync(log, 2)];
        }

        using var opened = Open(engine, segmentBytes);

        Assert.Equal(10, opened.NextOffset);
        Assert.Equal(expected, await ReadAsync(opened));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ABatchTheOffsetLiesInIsDroppedWhole(string engine, long segmentBytes)
    {
        using var log = Open(engine, segmentBytes);
        var written = await AppendAsync(log, 5);

        Assert.Equal(4, log.DropFrom(5));

        Assert.Equal(written.Take(2), await ReadAsync(log));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task AllOfItCanBeDropped(string engine, long segmentBytes)
    {
        using var log = Open(engine, segmentBytes);
        await AppendAsync(log, 5);

        Assert.Equal(0, log.DropFrom(0));

        Assert.Empty(await ReadAsync(log));
        Assert.Equal(await AppendAsync(log, 2), await ReadAsync(log));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ALogGoesOnAtAnotherOffset(string engine, long segmentBytes)
    {
        using var log = Open(engine, segmentBytes);
        await AppendAsync(log, 5);

        Assert.Equal(1000, log.RestartAt(1000));

        Assert.Equal(1000, log.LogStartOffset);
        Assert.Equal(1000, log.NextOffset);
        var written = await AppendAsync(log, 2);
        Assert.Equal(written, await ReadAsync(log));
        Assert.Equal(1004, log.NextOffset);
    }

    [Fact]
    public async Task ALogThatLeadsDropsNothing()
    {
        using var log = Open("file", 1 << 20);
        log.Lead(3);
        await AppendAsync(log, 5);

        Assert.Equal(10, log.DropFrom(4));
        Assert.Equal(10, log.RestartAt(1000));

        Assert.Equal(5, (await ReadAsync(log)).Count);
    }

    [Fact]
    public async Task ARecordIsOfTheEpochItsLeaderWroteItIn_AlsoAfterARestart()
    {
        using (var log = Open("file", 1 << 20))
        {
            await AppendAsync(log, 1);
            Assert.Equal(-1, log.LastLeaderEpoch);
            log.Lead(3);
            await AppendAsync(log, 2);
            log.Lead(7);
            await AppendAsync(log, 1);
        }

        using var opened = Open("file", 1 << 20);

        Assert.Equal(7, opened.LastLeaderEpoch);
        Assert.Equal(new EpochEnd(7, 8), opened.EndOfLeaderEpoch(7));
        Assert.Equal(new EpochEnd(3, 6), opened.EndOfLeaderEpoch(5));
        Assert.Equal(new EpochEnd(3, 6), opened.EndOfLeaderEpoch(3));
        // Of the records before it nothing is known but where they end.
        Assert.Equal(new EpochEnd(1, 2), opened.EndOfLeaderEpoch(1));
        Assert.Null(opened.EndOfLeaderEpoch(8));
        Assert.Null(opened.EndOfLeaderEpoch(-1));
        var batches = await opened.ReadBatchesAsync(0, cancellationToken: Ct);
        Assert.Equal([0, 3, 3, 7], batches.Select(b => BinaryPrimitives.ReadInt32BigEndian(b.AsSpan(12))));

        opened.Follow();
        opened.DropFrom(6);
        Assert.Equal(3, opened.LastLeaderEpoch);
    }

    [Fact]
    public async Task AFollowerNotesTheEpochsOfTheBatchesItCopies()
    {
        using var log = Open("file", 1 << 20);
        log.Follow();
        foreach (var (offset, epoch) in new[] { (0L, 2), (2L, 2), (4L, 5) })
        {
            var batch = TestRecordBatch.Create(offset, 2);
            BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(12), epoch);
            await log.AppendBatchAtOffsetAsync(batch, offset, Ct);
        }

        Assert.Equal(new EpochEnd(2, 4), log.EndOfLeaderEpoch(4));
        Assert.Equal(new EpochEnd(5, 6), log.EndOfLeaderEpoch(5));
    }

    /// <summary>Appends batches of two records each, and returns what tells them apart.</summary>
    private static async Task<List<string>> AppendAsync(PartitionLog log, int batches)
    {
        var written = new List<string>();
        for (var i = 0; i < batches; i++)
        {
            var batch = TestRecordBatch.Create(0, 2, valueSize: 50);
            await log.AppendBatchAsync(batch, Ct);
            written.Add(Convert.ToHexString(batch));
        }

        return written;
    }

    private static async Task<List<string>> ReadAsync(PartitionLog log)
        => [.. (await log.ReadBatchesAsync(log.LogStartOffset, 1 << 20, Ct)).Select(Convert.ToHexString)];
}
