using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.Transactions;

/// <summary>
/// The last stable offset is where the earliest open transaction starts, and the high watermark without one, also for
/// a consumer that asks while the last open transaction ends.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class TransactionIndexStableOffsetTests
{
    private static readonly TopicPartition Orders = new() { Topic = "orders", Partition = 0 };

    [Fact]
    public void ItIsWhereTheEarliestOpenTransactionStarts()
    {
        var index = new TransactionIndex();
        Assert.Equal(10, index.GetLastStableOffset(Orders, highWatermark: 10));

        index.RecordTransactionalBatch(Orders, producerId: 1, baseOffset: 4);
        index.RecordTransactionalBatch(Orders, producerId: 2, baseOffset: 2);
        Assert.Equal(2, index.GetLastStableOffset(Orders, highWatermark: 10));

        index.CommitTransaction(2, [Orders], commitOffset: 11);
        Assert.Equal(4, index.GetLastStableOffset(Orders, highWatermark: 10));

        index.AbortTransaction(1, [Orders], abortOffset: 12);
        Assert.Equal(13, index.GetLastStableOffset(Orders, highWatermark: 13));
    }

    [Fact(Timeout = 60_000)]
    public async Task ItIsAnsweredWhileTheLastOpenTransactionEnds()
    {
        var index = new TransactionIndex();
        using var done = new CancellationTokenSource();
        var transactions = Task.Run(() =>
        {
            while (!done.IsCancellationRequested)
            {
                index.RecordTransactionalBatch(Orders, producerId: 1, baseOffset: 4);
                index.CommitTransaction(1, [Orders], commitOffset: 5);
            }
        }, TestContext.Current.CancellationToken);

        try
        {
            for (var i = 0; i < 1_000_000; i++)
                Assert.True(index.GetLastStableOffset(Orders, highWatermark: 10) is 4 or 10);
        }
        finally
        {
            await done.CancelAsync();
            await transactions;
        }
    }
}
