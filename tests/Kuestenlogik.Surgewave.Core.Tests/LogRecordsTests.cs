using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// A reader that hands out payloads reads the records of the log's batches (#333): the adapters and the queue view
/// took each batch for one message and its bytes for the body.
/// </summary>
public sealed class LogRecordsTests : IDisposable
{
    private static readonly TopicPartition Partition = new() { Topic = "records", Partition = 0 };

    private readonly LogManager _logManager = TestLogManager.CreateInMemory();

    public void Dispose() => _logManager.Dispose();

    [Theory]
    [InlineData(KafkaConstants.Compression.None)]
    [InlineData(KafkaConstants.Compression.Gzip)]
    public async Task EveryRecordOfABatchIsOneRecordWithItsOwnOffset(int compression)
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.AppendBatchAsync(Partition, TestRecordBatch.Create(recordCount: 3, compression: compression), ct);
        await _logManager.AppendBatchAsync(Partition, TestRecordBatch.Create(recordCount: 2, compression: compression), ct);

        var batches = await _logManager.ReadBatchesAsync(Partition, 0, cancellationToken: ct);
        var records = LogRecords.From(batches, 0);

        Assert.Equal([0L, 1, 2, 3, 4], records.Select(r => r.Offset));
        Assert.Equal(["v0", "v1", "v2", "v0", "v1"], records.Select(r => Encoding.UTF8.GetString(r.Value.Span)));
        Assert.Equal(["k0", "k1", "k2", "k0", "k1"], records.Select(r => Encoding.UTF8.GetString(r.Key.Span)));
        Assert.Equal(5, LogRecords.NextOffset(batches, 0));
    }

    [Fact]
    public async Task ReadingFromInsideABatchLeavesOutTheRecordsBeforeTheOffset()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.AppendBatchAsync(Partition, TestRecordBatch.Create(recordCount: 4), ct);

        var batches = await _logManager.ReadBatchesAsync(Partition, 2, cancellationToken: ct);

        Assert.Equal([2L, 3], LogRecords.From(batches, 2).Select(r => r.Offset));
        Assert.Equal(4, LogRecords.NextOffset(batches, 2));
    }

    [Fact]
    public async Task ATransactionsMarkerIsNoRecordAndIsReadPast()
    {
        var ct = TestContext.Current.CancellationToken;
        const short control = 0x20;
        await _logManager.AppendBatchAsync(Partition, TestRecordBatch.Create(recordCount: 1), ct);
        await _logManager.AppendBatchAsync(Partition, TestRecordBatch.Create(recordCount: 1, attributes: control), ct);

        var batches = await _logManager.ReadBatchesAsync(Partition, 0, cancellationToken: ct);

        Assert.Equal([0L], LogRecords.From(batches, 0).Select(r => r.Offset));
        Assert.Equal(2, LogRecords.NextOffset(batches, 0));
    }

    [Fact]
    public void WithNothingReadTheOffsetStaysWhereItWas()
    {
        Assert.Empty(LogRecords.From([], 7));
        Assert.Equal(7, LogRecords.NextOffset([], 7));
    }
}
