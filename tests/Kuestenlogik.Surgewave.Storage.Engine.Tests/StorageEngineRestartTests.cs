using System.Buffers.Binary;
using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Lmdb;
using Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;
using Kuestenlogik.Surgewave.Storage.Engine.RocksDb;
using Kuestenlogik.Surgewave.Storage.Engine.S3;
using Kuestenlogik.Surgewave.Storage.Engine.Sqlite;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using Batches = Kuestenlogik.Surgewave.Testing.TestRecordBatch;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// What every storage engine that keeps its records owes a partition: they are there when the broker starts again,
/// whether or not it stopped in order, each at its offset, and those of a deleted topic are not.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class StorageEngineRestartTests : IDisposable
{
    private const int RecordsPerBatch = 2;
    private const long Time = 1_700_000_000_000;

    private static readonly TopicPartition Tp = new() { Topic = "kept", Partition = 3 };

    private readonly string _root = Directory.CreateTempSubdirectory("surgewave-engines-").FullName;
    private readonly ConcurrentDictionary<string, byte[]> _bucket = new();

    public static TheoryData<string> Engines => ["file", "sqlite", "lmdb", "rocksdb", "s3", "objectstore"];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Data => Path.Combine(_root, "data");

    private string Store => Path.Combine(_root, "store");

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private ILogSegmentFactory FactoryOf(string engine) => engine switch
    {
        "file" => FileLogSegmentFactory.Create(),
        "sqlite" => SqliteLogSegmentFactory.Create(),
        "lmdb" => LmdbLogSegmentFactory.Create(),
        "rocksdb" => RocksDbLogSegmentFactory.Create(),
        "s3" => S3LogSegmentFactory.Create(() => new InMemoryS3Client(_bucket), "bucket", batchFlushCount: 3),
        _ => ObjectStoreLogSegmentFactory.Create(
            new LocalFileObjectStoreProvider(Store),
            new ObjectStoreConfig { WriteBufferSizeBytes = 1024, DefaultMaxSegmentSize = 1 << 20, CacheDirectory = Path.Combine(_root, "cache") }),
    };

    private PartitionLog Open(string engine, string? directory = null, long segmentBytes = 1 << 20)
        => new(Directory.CreateDirectory(directory ?? Data).FullName, Tp, FactoryOf(engine), segmentBytes);

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task TheRecordsAreThereAfterARestart(string engine)
    {
        long[] all = [.. Enumerable.Range(0, 20).Select(i => (long)i * RecordsPerBatch)];
        long size;
        using (var log = Open(engine, segmentBytes: 500))
        {
            await AppendAsync(log, batches: 20);
            Assert.True(log.Segments.Count > 2);
            Assert.Equal(all, await ReadAsync(log));
            size = log.TotalSize;
        }

        using var again = Open(engine, segmentBytes: 500);

        Assert.Equal((0, 40), (again.LogStartOffset, again.NextOffset));
        Assert.Equal(size, again.TotalSize);
        Assert.Equal(all, await ReadAsync(again));
        Assert.Equal(Time + 19, again.Segments[^1].MaxTimestamp);
        await AppendAsync(again, batches: 1);
        Assert.Equal([.. all, 40], await ReadAsync(again));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ARecordInTheMiddleOfABatchAndOfTheLogIsFound(string engine)
    {
        using (var log = Open(engine))
        {
            await AppendAsync(log, batches: 12);
            await ExpectAsync(log);
        }

        using var again = Open(engine);
        await ExpectAsync(again);

        static async Task ExpectAsync(PartitionLog log)
        {
            for (var offset = 0; offset < 24; offset++)
            {
                var batches = await log.ReadBatchesAsync(offset, maxBytes: 1, Ct);
                Assert.Equal(offset / RecordsPerBatch * RecordsPerBatch, OffsetOf(Assert.Single(batches)));
            }

            Assert.Equal(10, log.FindOffsetByTimestamp(Time + 5));
            Assert.Null(log.FindOffsetByTimestamp(Time + 100));
        }
    }

    [Theory]
    [InlineData("file")]
    [InlineData("sqlite")]
    [InlineData("rocksdb")]
    [InlineData("lmdb")]
    public async Task ABrokerThatIsKilledFindsWhatItWrote(string engine)
    {
        using var log = Open(engine);
        await AppendAsync(log, batches: 5);
        foreach (var segment in log.Segments)
            await segment.FlushAsync(Ct);

        // What is on the disk at this moment, with nothing closed.
        var copy = Path.Combine(_root, "copy");
        CopyDirectory(Data, copy);
        using var again = Open(engine, copy);

        Assert.Equal(10, again.NextOffset);
        Assert.Equal([0L, 2, 4, 6, 8], await ReadAsync(again));
    }

    [Theory]
    [InlineData("s3", 3)]
    [InlineData("objectstore", 12)]
    public async Task ABrokerThatIsKilledAndLosesItsDiskFindsWhatIsInTheStore(string engine, int stored)
    {
        using var log = Open(engine);
        await AppendAsync(log, batches: stored + 1);

        Directory.Delete(Data, recursive: true);

        using var again = Open(engine);

        Assert.InRange(again.NextOffset, stored * RecordsPerBatch, (stored + 1) * RecordsPerBatch);
        Assert.Equal(Enumerable.Range(0, (int)again.NextOffset / RecordsPerBatch).Select(i => (long)i * RecordsPerBatch), await ReadAsync(again));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ALogThatWasCutStaysCut(string engine)
    {
        using (var log = Open(engine, segmentBytes: 500))
        {
            await AppendAsync(log, batches: 12);
            Assert.Equal(10, log.DropFrom(10));
            Assert.Equal([0L, 2, 4, 6, 8], await ReadAsync(log));
        }

        using var again = Open(engine, segmentBytes: 500);

        Assert.Equal(10, again.NextOffset);
        await AppendAsync(again, batches: 1);
        Assert.Equal([0L, 2, 4, 6, 8, 10], await ReadAsync(again));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task TopicsAreApart_AndADeletedOneDoesNotComeBack(string engine)
    {
        using var logs = new LogManager(Data, FactoryOf(engine));
        foreach (var (topic, batches) in new[] { ("first", 2), ("second", 4) })
        {
            await logs.CreateTopicAsync(topic, 1, cancellationToken: Ct);
            await AppendAsync(logs.GetOrCreateLog(new() { Topic = topic, Partition = 0 }), batches);
        }

        var first = new TopicPartition { Topic = "first", Partition = 0 };
        var second = new TopicPartition { Topic = "second", Partition = 0 };
        Assert.Equal([0L, 2], await ReadAsync(logs.GetLog(first)!));

        await logs.DeleteTopicAsync("first", Ct);
        await logs.CreateTopicAsync("first", 1, cancellationToken: Ct);

        Assert.Equal(0, logs.GetOrCreateLog(first).NextOffset);
        Assert.Equal([0L, 2, 4, 6], await ReadAsync(logs.GetLog(second)!));
        await AppendAsync(logs.GetLog(first)!, batches: 1);
        Assert.Equal([0L], await ReadAsync(logs.GetLog(first)!));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ReadersAndTheWriterDoNotDisturbEachOther(string engine)
    {
        const int batches = 200;
        using var log = Open(engine, segmentBytes: 5000);

        var readers = Enumerable.Range(0, 3).Select(_ => Task.Run(async () =>
        {
            for (long offset = 0; offset < batches * RecordsPerBatch;)
            {
                await log.WaitForAppendAsync(offset, TimeSpan.FromSeconds(30), Ct);
                foreach (var batch in await log.ReadBatchesAsync(offset, maxBytes: 500, Ct))
                {
                    Assert.Equal(offset, OffsetOf(batch));
                    offset += RecordsPerBatch;
                }
            }
        }, Ct)).ToArray();
        await AppendAsync(log, batches);

        await Task.WhenAll(readers).WaitAsync(TimeSpan.FromSeconds(60), Ct);
    }

    [Fact]
    public async Task WhatTheBucketDoesNotTakeIsReadAndOfferedAgain()
    {
        var client = new InMemoryS3Client(_bucket);
        var factory = S3LogSegmentFactory.Create(() => client, "bucket", batchFlushCount: 2);
        using (var segment = factory.CreateSegment("dir", 0, createNew: true))
        {
            await segment.AppendBatchAsync(Batches.Create(2, baseOffset: 0), Ct);
            client.Refuses = true;
            await Assert.ThrowsAsync<Amazon.S3.AmazonS3Exception>(async () => await segment.AppendBatchAsync(Batches.Create(2, baseOffset: 2), Ct));

            Assert.Equal(2, (await segment.ReadBatchesAsync(0, 1 << 20, Ct)).Count);
            client.Refuses = false;
        }

        Assert.Equal([0L], factory.FindSegments("dir"));
        using var again = factory.CreateSegment("dir", 0, createNew: false);
        Assert.Equal(4, again.CurrentOffset);
    }

    // As versions up to 0.7 wrote it: without the end and the size of a batch.
    [Fact]
    public async Task ABucketOfAnEarlierVersionIsRead()
    {
        for (var i = 0; i < 3; i++)
            _bucket[$"surgewave/dir/{0:D20}/{i * 2:D20}.batch"] = Batches.Create(2, baseOffset: i * 2, timestamp: Time + i);
        _bucket[$"surgewave/dir/{0:D20}/_index.json"] =
            """{"Offsets":[{"Offset":0,"Key":"k","Timestamp":0,"RecordCount":0,"Size":0},{"Offset":2,"Key":"k","Timestamp":0,"RecordCount":0,"Size":0}]}"""u8.ToArray();

        using var segment = FactoryOf("s3").CreateSegment("dir", 0, createNew: false);

        Assert.Equal((6L, Time + 2), (segment.CurrentOffset, segment.MaxTimestamp));
        Assert.Equal(3, (await segment.ReadBatchesAsync(0, 1 << 20, Ct)).Count);
    }

    [Theory]
    [InlineData("/data/orders/partition-7", "orders", 7)]
    [InlineData(@"C:\data\orders\partition-7", "orders", 7)]
    [InlineData("/data/orders/7", "orders", 7)]
    [InlineData("/data/orders-7", "orders", 7)]
    [InlineData("orders", "orders", 0)]
    [InlineData("", "default", 0)]
    public void TheObjectStoreTellsPartitionsApart(string directory, string topic, int partition)
        => Assert.Equal((topic, partition), ObjectStoreEngineFactory.ParseDirectoryPath(directory));

    private static async Task AppendAsync(IPartitionLog log, int batches)
    {
        for (var i = 0; i < batches; i++)
            await log.AppendBatchAsync(Batches.Create(RecordsPerBatch, timestamp: Time + (log.NextOffset / RecordsPerBatch)), Ct);
    }

    private static async Task<List<long>> ReadAsync(IPartitionLog log)
    {
        var found = new List<long>();
        for (var offset = log.LogStartOffset; offset < log.NextOffset;)
        {
            var batches = await log.ReadBatchesAsync(offset, cancellationToken: Ct);
            Assert.NotEmpty(batches);
            found.AddRange(batches.Select(OffsetOf));
            offset = found[^1] + RecordsPerBatch;
        }

        return found;
    }

    private static long OffsetOf(byte[] batch) => BinaryPrimitives.ReadInt64BigEndian(batch);

    private static void CopyDirectory(string from, string to)
    {
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            using var source = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var copy = File.Create(target);
            source.CopyTo(copy);
        }
    }
}
