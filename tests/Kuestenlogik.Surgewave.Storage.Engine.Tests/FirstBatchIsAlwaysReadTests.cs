using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using ProducerBatch = Kuestenlogik.Surgewave.Testing.TestRecordBatch;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// A read returns the first batch at its offset however little it asks for, and no more than it asks for after that: a
/// consumer whose fetch is smaller than a batch would never get past it otherwise (#303).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class FirstBatchIsAlwaysReadTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-first-batch-tests", Guid.NewGuid().ToString("N"));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // A large batch between small ones, in one segment and in one for every batch.
    [Theory]
    [InlineData(true, 1)]
    [InlineData(true, 1_000_000)]
    [InlineData(false, 1)]
    [InlineData(false, 1_000_000)]
    public async Task EveryReadPathOfAPartition(bool useMmap, long maxSegmentBytes)
    {
        using var log = new PartitionLog(
            _directory, new TopicPartition { Topic = "large", Partition = 0 }, FileLogSegmentFactory.Create(useMmap: useMmap), maxSegmentBytes);
        await log.AppendBatchAsync(ProducerBatch.Create(), Ct);
        await log.AppendBatchAsync(ProducerBatch.Create(recordCount: 500), Ct);
        await log.AppendBatchAsync(ProducerBatch.Create(), Ct);
        await log.AppendBatchAsync(ProducerBatch.Create(), Ct);

        foreach (var (from, maxBytes, expected) in new (long, int, long[])[]
        {
            (1, 100, [1]),
            (1, 0, [1]),
            (0, 100, [0]),
            (0, 1_000, [0]),
            (501, 1_000, [501, 502]),
            (0, 1_000_000, [0, 1, 501, 502]),
        })
        {
            Assert.Equal(expected, (await log.ReadBatchesAsync(from, maxBytes, Ct)).Select(batch => OffsetOf(batch)));
            var (data, offsets) = await log.ReadBatchesContiguousAsync(from, maxBytes, Ct);
            Assert.Equal(expected, offsets.Select(at => OffsetOf(data.Span[at..])));
            using var read = await log.ReadContiguousAsync(from, maxBytes, Ct);
            Assert.Equal(expected, read.BatchOffsets.Select(at => OffsetOf(read.Data.Span[at..])));
            Assert.Equal(read.Data.Length, RecordBatchSpan.WholeBatchesIn(read.Data.Span, int.MaxValue));
        }
    }

    [Fact]
    public async Task TheMemoryMappedReader()
    {
        Directory.CreateDirectory(_directory);
        var path = Path.Combine(_directory, "segment.log");
        var large = ProducerBatch.Create(recordCount: 500);
        await File.WriteAllBytesAsync(path, [.. large, .. ProducerBatch.Create(baseOffset: 500)], Ct);
        using var reader = new MemoryMappedLogReader(path);
        reader.RefreshMapping();

        Assert.Equal(large, Assert.Single(reader.ReadBatches(0, 100)));
        Assert.Equal(large, reader.ReadBatchesContiguous(0, 100).Data);
    }

    [Fact]
    public void WholeBatchesOfABuffer()
    {
        var batch = ProducerBatch.Create();
        byte[] two = [.. batch, .. batch];

        Assert.Equal(batch.Length, RecordBatchSpan.WholeBatchesIn(two, 1));
        Assert.Equal(batch.Length, RecordBatchSpan.WholeBatchesIn(two, two.Length - 1));
        Assert.Equal(two.Length, RecordBatchSpan.WholeBatchesIn(two, two.Length));
        Assert.Equal(batch.Length, RecordBatchSpan.WholeBatchesIn(two.AsSpan(0, two.Length - 1), int.MaxValue));
        Assert.Equal(0, RecordBatchSpan.WholeBatchesIn(batch.AsSpan(0, 20), int.MaxValue));
        Assert.Equal(0, RecordBatchSpan.WholeBatchesIn([], int.MaxValue));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, recursive: true);
    }

    private static long OffsetOf(ReadOnlySpan<byte> batch) => BinaryPrimitives.ReadInt64BigEndian(batch);
}
