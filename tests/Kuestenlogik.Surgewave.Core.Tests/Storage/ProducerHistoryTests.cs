using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests.Storage;

/// <summary>
/// A log knows from its own batches what its producers wrote last and which transactions are open or were aborted: after a
/// restart, after a crash, and as the copy another broker takes the leadership over with.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ProducerHistoryTests : IDisposable
{
    private const long Producer = 7;
    private const short Transactional = KafkaConstants.Attributes.IsTransactionalBit;

    private static readonly TopicPartition Tp = new() { Topic = "producers", Partition = 0 };

    private readonly string _root = Directory.CreateTempSubdirectory("surgewave-producers-").FullName;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private PartitionLog Open(string directory = "log", long segmentBytes = 1 << 20)
        => new(Directory.CreateDirectory(Path.Combine(_root, directory)).FullName, Tp, FileLogSegmentFactory.Create(), segmentBytes);

    [Theory]
    [InlineData("file")]
    [InlineData("memory")]
    [InlineData("ephemeral")]
    public async Task TheLastFiveBatchesAreKnownAgain(string kind)
    {
        using IPartitionLog log = kind switch
        {
            "file" => Open(),
            "memory" => new PartitionLog(_root, Tp, new MemoryLogSegmentFactory()),
            _ => new EphemeralPartitionLog(Tp, bufferBytes: 1 << 20, maxEntries: 100),
        };
        var producers = log.Producers!;
        Assert.Equal(ProducerSequenceState.Unknown, producers.Check(Producer, 0, 0, 1).State);

        for (var i = 0; i < 6; i++)
            await WriteAsync(log, sequence: i * 2);

        for (var i = 1; i < 6; i++)
            Assert.Equal(new(ProducerSequenceState.Duplicate, i * 2), producers.Check(Producer, 0, i * 2, 1));
        Assert.Equal(ProducerSequenceState.OutOfOrder, producers.Check(Producer, 0, 0, 1).State);
        Assert.Equal(ProducerSequenceState.OutOfOrder, producers.Check(Producer, 0, 14, 1).State);
        Assert.Equal(ProducerSequenceState.Next, producers.Check(Producer, 0, 12, 1).State);

        // A new instance begins anew, and the one before it is out.
        Assert.Equal(ProducerSequenceState.Next, producers.Check(Producer, 1, 0, 1).State);
        Assert.Equal(ProducerSequenceState.OutOfOrder, producers.Check(Producer, 1, 12, 1).State);
        await WriteAsync(log, sequence: 0, epoch: 1);
        Assert.Equal(ProducerSequenceState.Fenced, producers.Check(Producer, 0, 12, 1).State);
        Assert.Equal(ProducerSequenceState.Unknown, producers.Check(Producer + 1, 0, 12, 1).State);
    }

    [Fact]
    public async Task TheSequenceStartsAgainBehindTheLargestNumber()
    {
        using var log = Open();
        await WriteAsync(log, sequence: int.MaxValue - 1);
        Assert.Equal(ProducerSequenceState.Next, log.Producers.Check(Producer, 0, 0, 1).State);
        await WriteAsync(log, sequence: 0);
        Assert.Equal(ProducerSequenceState.Next, log.Producers.Check(Producer, 0, 2, 1).State);
    }

    [Theory]
    [InlineData(Restart.Closed)]
    [InlineData(Restart.CrashedAfterASave)]
    [InlineData(Restart.CrashedWithoutAFile)]
    [InlineData(Restart.FileIncomplete)]
    [InlineData(Restart.Copied)]
    public async Task ItIsKnownAfterARestartAndInACopy(Restart restart)
    {
        var log = Open();
        await WriteAsync(log, sequence: 0, transactional: true);               // 0, aborted at 2
        await EndAsync(log, commit: false);
        await WriteAsync(log, sequence: 2, transactional: true);               // 3, committed at 5
        if (restart is Restart.CrashedAfterASave or Restart.FileIncomplete)
            log.SaveProducers();
        await EndAsync(log, commit: true);
        await WriteAsync(log, sequence: 0, producer: 8, transactional: true);  // 6, open
        await WriteAsync(log, sequence: 4);                                    // 8
        Expect(log);

        using var again = await RestartAsync(log, restart);

        Assert.Equal(10, again.NextOffset);
        Expect(again);

        static void Expect(PartitionLog log)
        {
            var producers = log.Producers;
            Assert.True(producers.IsAborted(Producer, 0));
            Assert.False(producers.IsAborted(Producer, 3));
            Assert.False(producers.IsAborted(Producer, 8));
            Assert.False(producers.HasOpenTransaction(Producer));
            Assert.True(producers.HasOpenTransaction(8));
            Assert.Equal(6, producers.LastStableOffset(log.HighWatermark));
            Assert.Equal(new(ProducerSequenceState.Duplicate, 8), producers.Check(Producer, 0, 4, 1));
            Assert.Equal(new(ProducerSequenceState.Duplicate, 3), producers.Check(Producer, 0, 2, 1));
            Assert.Equal(ProducerSequenceState.Next, producers.Check(Producer, 0, 6, 1).State);
            Assert.Equal(
                [(Producer, 5, -1L), (8L, 1, 6L)],
                producers.Producers().OrderBy(p => p.ProducerId).Select(p => (p.ProducerId, p.LastSequence, p.TransactionStartOffset)));
        }
    }

    [Fact]
    public async Task WhatIsSavedAtTheEndOfASegmentReachesPastTheLastSegments()
    {
        var log = Open(segmentBytes: 250);
        await WriteAsync(log, sequence: 0, transactional: true);
        await EndAsync(log, commit: false);
        for (var i = 1; i < 20; i++)
            await WriteAsync(log, sequence: i * 2);
        Assert.True(log.Segments.Count > 5);

        using var again = await RestartAsync(log, Restart.CrashedAfterASave);

        Assert.True(again.Producers.IsAborted(Producer, 0));
        Assert.Equal(ProducerSequenceState.Next, again.Producers.Check(Producer, 0, 40, 1).State);
    }

    [Fact]
    public async Task ATransactionThatEndedInDroppedRecordsIsOpenAgain()
    {
        var log = Open();
        await WriteAsync(log, sequence: 0, transactional: true);                // 0, aborted at 2
        await EndAsync(log, commit: false);
        log.HoldHighWatermark();
        await WriteAsync(log, sequence: 2, transactional: true);                // 3, committed at 5
        await EndAsync(log, commit: true);
        await WriteAsync(log, sequence: 0, producer: 8, transactional: true);   // 6, aborted at 8
        await EndAsync(log, commit: false, producer: 8);
        await WriteAsync(log, sequence: 0, producer: 9, transactional: true);   // 9

        Assert.Equal(8, log.DropFrom(8));
        Expect(log, open: [8L]);
        Assert.Equal(5, log.DropFrom(5));
        Expect(log, open: [Producer]);

        // And after a crash right behind it.
        using var again = await RestartAsync(log, Restart.CrashedAfterASave);
        Expect(again, open: [Producer]);

        await EndAsync(again, commit: false);
        Assert.True(again.Producers.IsAborted(Producer, 3));

        static void Expect(PartitionLog log, long[] open)
        {
            Assert.True(log.Producers.IsAborted(Producer, 0));
            Assert.False(log.Producers.IsAborted(8, 6));
            Assert.Equal(open, new long[] { Producer, 8, 9 }.Where(log.Producers.HasOpenTransaction));
            Assert.Equal(new(ProducerSequenceState.Duplicate, 3), log.Producers.Check(Producer, 0, 2, 1));
            Assert.Equal(ProducerSequenceState.Unknown, log.Producers.Check(9, 0, 0, 1).State);
        }
    }

    [Fact]
    public async Task AFileAboutMoreThanTheLogHasIsCut()
    {
        var log = Open();
        await WriteAsync(log, sequence: 0);
        var directory = Copy(log);
        await WriteAsync(log, sequence: 2);
        log.SaveProducers();
        File.Copy(Path.Combine(DirectoryOf(log), "producers"), Path.Combine(DirectoryOf(directory), "producers"), overwrite: true);
        log.Dispose();

        using var again = Open(directory);

        Assert.Equal(2, again.NextOffset);
        Assert.Equal(ProducerSequenceState.Next, again.Producers.Check(Producer, 0, 2, 1).State);
    }

    [Fact]
    public async Task ATransactionIsOverForConsumersOnceItsEndIsReplicated()
    {
        using var log = Open();
        await WriteAsync(log, sequence: 0, transactional: true);
        log.HoldHighWatermark();
        await EndAsync(log, commit: true);
        await WriteAsync(log, sequence: 2);

        // A leader that took over now would find it open.
        log.AdvanceHighWatermark(2);
        Assert.Equal(0, log.Producers.LastStableOffset(log.HighWatermark));

        log.AdvanceHighWatermark(3);
        Assert.Equal(3, log.Producers.LastStableOffset(log.HighWatermark));
    }

    [Fact]
    public async Task OfALogWithoutTheFileOnlyRecentTransactionsAreOpen()
    {
        var log = Open();
        await WriteAsync(log, sequence: 0, transactional: true, written: DateTimeOffset.UtcNow.AddHours(-2));
        await WriteAsync(log, sequence: 0, producer: 8, transactional: true);

        using var again = await RestartAsync(log, Restart.CrashedWithoutAFile);

        Assert.False(again.Producers.HasOpenTransaction(Producer));
        Assert.True(again.Producers.HasOpenTransaction(8));
    }

    [Fact]
    public async Task ALogThatGoesOnFurtherAheadForgetsIt()
    {
        var log = Open();
        await WriteAsync(log, sequence: 0, transactional: true);
        log.SaveProducers();

        log.RestartAt(100);
        Assert.False(log.Producers.HasOpenTransaction(Producer));
        using var again = await RestartAsync(log, Restart.CrashedAfterASave);

        Assert.Equal(100, again.NextOffset);
        Assert.Equal(100, again.Producers.LastStableOffset(again.HighWatermark));
        Assert.Empty(again.Producers.Producers());
    }

    [Fact]
    public async Task WhatIsOfNoMoreUseIsForgotten()
    {
        using var log = new EphemeralPartitionLog(Tp, bufferBytes: 1 << 20, maxEntries: 100);
        await WriteAsync(log, sequence: 0, transactional: true);               // 0, aborted at 2
        await EndAsync(log, commit: false);
        await WriteAsync(log, sequence: 0, producer: 8, transactional: true);  // 3, open
        var now = DateTimeOffset.UtcNow;

        log.Producers.Prune(logStartOffset: 2, now.AddHours(23).ToUnixTimeMilliseconds());
        Assert.True(log.Producers.IsAborted(Producer, 0));
        Assert.Equal(2, log.Producers.Producers().Count);

        log.Producers.Prune(logStartOffset: 3, now.AddHours(25).ToUnixTimeMilliseconds());
        Assert.False(log.Producers.IsAborted(Producer, 0));
        Assert.Equal([8L], log.Producers.Producers().Select(p => p.ProducerId));
    }

    private static ValueTask<long> WriteAsync(
        IPartitionLog log, int sequence, long producer = Producer, short epoch = 0, bool transactional = false, DateTimeOffset? written = null)
        => log.AppendBatchAsync(
            TestRecordBatch.Create(
                2, producerId: producer, producerEpoch: epoch, baseSequence: sequence, attributes: transactional ? Transactional : (short)0,
                timestamp: (written ?? DateTimeOffset.UtcNow).ToUnixTimeMilliseconds()),
            Ct);

    private static ValueTask<long> EndAsync(IPartitionLog log, bool commit, long producer = Producer)
        => log.AppendBatchAsync(
            ControlBatchBuilder.BuildTransactionMarker(
                producer, 0, commit ? KafkaConstants.ControlRecordType.Commit : KafkaConstants.ControlRecordType.Abort),
            Ct);

    private static string DirectoryOf(PartitionLog log) => Path.GetDirectoryName(((IFileLogSegment)log.Segments[0]).LogFilePath)!;

    private string DirectoryOf(string log) => Path.Combine(_root, log, Tp.Topic, "partition-0");

    // A crash is what is on the disk while the log is open still.
    private string Copy(PartitionLog log)
    {
        var again = "again-" + Guid.NewGuid().ToString("N");
        var target = Directory.CreateDirectory(DirectoryOf(again)).FullName;
        foreach (var segment in log.Segments)
            segment.FlushAsync(Ct).AsTask().GetAwaiter().GetResult();
        foreach (var file in Directory.GetFiles(DirectoryOf(log)))
        {
            using var from = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var to = File.Create(Path.Combine(target, Path.GetFileName(file)));
            from.CopyTo(to);
        }

        return again;
    }

    private async Task<PartitionLog> RestartAsync(PartitionLog log, Restart restart)
    {
        if (restart == Restart.Closed)
        {
            log.Dispose();
            return Open();
        }

        if (restart == Restart.Copied)
        {
            var follower = Open("follower");
            foreach (var batch in await log.ReadBatchesAsync(0, cancellationToken: Ct))
                await follower.AppendBatchAtOffsetAsync(batch, System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(batch), Ct);
            log.Dispose();
            return follower;
        }

        var directory = Copy(log);
        log.Dispose();
        var file = Path.Combine(DirectoryOf(directory), "producers");
        if (restart == Restart.CrashedWithoutAFile)
            File.Delete(file);
        else if (restart == Restart.FileIncomplete)
            await File.WriteAllLinesAsync(file, (await File.ReadAllLinesAsync(file, Ct))[..^1], Ct);
        return Open(directory);
    }

    /// <summary>How the log came to be opened.</summary>
    public enum Restart
    {
        /// <summary>After it was closed.</summary>
        Closed,

        /// <summary>After a crash some batches behind what was saved.</summary>
        CrashedAfterASave,

        /// <summary>With no file, as an earlier version leaves it.</summary>
        CrashedWithoutAFile,

        /// <summary>With a file whose end is missing.</summary>
        FileIncomplete,

        /// <summary>As the follower's copy.</summary>
        Copied,
    }
}
