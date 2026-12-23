using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using Batches = Kuestenlogik.Surgewave.Testing.TestRecordBatch;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// The batch that fills a segment in memory. It was refused, as it reached past the segment's size, and as the segment was not
/// full without it, the partition took none from then on.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class FullMemorySegmentTests
{
    [Theory]
    [InlineData(10)]
    [InlineData(200)]
    public async Task TheBatchThatFillsASegmentIsKept_AndTheNextGoesOnInAnother(long segmentBytes)
    {
        var ct = TestContext.Current.CancellationToken;
        using var log = new PartitionLog(
            "unused", new TopicPartition { Topic = "orders", Partition = 0 }, new MemoryLogSegmentFactory(), segmentBytes);

        for (var i = 0; i < 9; i++)
            Assert.Equal(i, await log.AppendBatchAsync(Batches.Create(), ct));

        Assert.True(log.Segments.Count > 2);
        for (var i = 0; i < 9; i++)
            Assert.NotEmpty(await log.ReadBatchesAsync(i, 1, ct));
    }

    [Fact]
    public async Task AnEngineInMemoryTakesItToo()
    {
        using var engine = new MemoryStorageEngine(0, 200);
        for (var i = 0; !engine.IsFull; i++)
        {
            Assert.True(i < 9);
            await engine.AppendAsync(Batches.Create(baseOffset: i), TestContext.Current.CancellationToken);
        }

        Assert.True(engine.Size >= 200);
    }
}
