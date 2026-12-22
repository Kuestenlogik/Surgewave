using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests.Storage;

/// <summary>
/// What a produced batch is checked for before it is appended, as Kafka's LogValidator checks it (#323).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ProducedBatchValidatorTests
{
    private const short Control = 0x20;

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(500)]
    public void ABatchAsAProducerWritesItIsTaken(int recordCount)
    {
        Assert.Null(ProducedBatchValidator.Validate(TestRecordBatch.Create(recordCount), compactedTopic: true));
    }

    [Theory]
    [InlineData(KafkaConstants.Compression.Gzip)]
    [InlineData(KafkaConstants.Compression.Snappy)]
    [InlineData(KafkaConstants.Compression.Lz4)]
    [InlineData(KafkaConstants.Compression.Zstd)]
    public void ACompressedBatchIsReadThroughItsCodec(int compression)
    {
        Assert.Null(ProducedBatchValidator.Validate(TestRecordBatch.Create(40, compression: compression), compactedTopic: false));

        // And what is wrong with its records is found behind the codec.
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(40, compression: compression, offsetDeltaOf: i => i == 7 ? 9 : i), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Equal([7], refusal.RecordErrors.Select(e => e.RecordIndex));
    }

    [Fact]
    public void ABatchOfAnOlderMagicIsRefused()
    {
        var refusal = ProducedBatchValidator.Validate(TestRecordBatch.Create(magic: 1), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Contains("magic version 2", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(3, 0, 2)] // counts no record
    [InlineData(3, -1, 2)]
    [InlineData(3, 2, 2)] // counts fewer than its offsets span
    [InlineData(3, 4, 2)] // counts more
    [InlineData(3, 3, -1)] // no offset range
    public void ABatchWhoseHeaderDisagreesWithItselfIsRefused(int records, int countInHeader, int lastOffsetDelta)
    {
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(records, countInHeader: countInHeader, lastOffsetDelta: lastOffsetDelta), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Empty(refusal.RecordErrors);
    }

    [Fact]
    public void AControlBatchFromAClientIsRefused()
    {
        // A transaction's commit or abort marker is the coordinator's to write. Taken from a client, any producer
        // could end another's transaction for every reader of the partition.
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(producerId: 7, producerEpoch: 0, baseSequence: 0, attributes: Control), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Contains("control records", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AProducerIdWithoutASequenceIsRefused()
    {
        Assert.NotNull(ProducedBatchValidator.Validate(
            TestRecordBatch.Create(producerId: 7, producerEpoch: 0, baseSequence: -1), compactedTopic: false));
        Assert.Null(ProducedBatchValidator.Validate(
            TestRecordBatch.Create(producerId: 7, producerEpoch: 0, baseSequence: 0), compactedTopic: false));
    }

    [Theory]
    [InlineData(1, 2)] // two records swapped: the header is consistent with itself
    [InlineData(2, 1)]
    [InlineData(1, -1)]
    [InlineData(1, 1000)]
    public void ARecordWhoseOffsetDeltaIsNotItsIndexIsRefused(int index, int delta)
    {
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(4, offsetDeltaOf: i => i == index ? delta : i), compactedTopic: false);

        Assert.NotNull(refusal);
        var error = Assert.Single(refusal.RecordErrors);
        Assert.Equal(index, error.RecordIndex);
        Assert.Contains($"offset delta {delta} but expected {index}", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ARecordWithoutAKeyIsRefusedOnACompactedTopicOnly()
    {
        var batch = TestRecordBatch.Create(2, withKeys: false);

        Assert.Null(ProducedBatchValidator.Validate(batch, compactedTopic: false));
        var refusal = ProducedBatchValidator.Validate(batch, compactedTopic: true);

        Assert.NotNull(refusal);
        Assert.Equal([0, 1], refusal.RecordErrors.Select(e => e.RecordIndex));
    }

    [Fact]
    public void ABatchIsNotLookedAtFurtherAfterThreeRecordErrors()
    {
        var refusal = ProducedBatchValidator.Validate(TestRecordBatch.Create(50, offsetDeltaOf: i => i + 1), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Equal([0, 1, 2], refusal.RecordErrors.Select(e => e.RecordIndex));
        Assert.Contains("at least 3", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ABatchThatHoldsFewerRecordsThanItCountsIsRefused()
    {
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(2, countInHeader: 3, lastOffsetDelta: 2), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Contains("Record 2 of 3", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ABatchThatHoldsMoreThanTheRecordsItCountsIsRefused()
    {
        var refusal = ProducedBatchValidator.Validate(
            TestRecordBatch.Create(3, countInHeader: 2, lastOffsetDelta: 1), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Contains("after the 2 records it counts", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ABatchWhoseRecordsDoNotDecompressIsRefused()
    {
        var batch = TestRecordBatch.Create(5, compression: KafkaConstants.Compression.Zstd);
        Array.Fill(batch, (byte)0x5A, KafkaConstants.RecordBatch.HeaderSize, batch.Length - KafkaConstants.RecordBatch.HeaderSize);

        var refusal = ProducedBatchValidator.Validate(batch, compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.Contains("decompressed", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(-1001, false)]
    [InlineData(-1000, true)]
    [InlineData(500, true)]
    [InlineData(501, false)]
    public void ATimestampIsTakenUpToTheTopicsBounds(long fromNow, bool taken)
    {
        const long now = TestRecordBatch.Timestamp;
        var rules = new TimestampRules(false, BeforeMaxMs: 1000, AfterMaxMs: 500);
        var batch = TestRecordBatch.Create(3, timestampDeltaOf: i => i == 1 ? fromNow : 0, compression: KafkaConstants.Compression.Lz4);

        var refusal = ProducedBatchValidator.Validate(batch, compactedTopic: false, rules, now);

        Assert.Equal(taken, refusal is null);
        if (refusal is null)
            return;
        Assert.True(refusal.IsForTimestamps);
        var error = Assert.Single(refusal.RecordErrors);
        Assert.Equal(1, error.RecordIndex);
        Assert.Contains($"[{now - 1000}, {now + 500}]", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void WhereTheBrokerStampsTheBatch_AndForARecordWithoutATimestamp_NoBoundApplies()
    {
        var bounds = new TimestampRules(IsAppendTime: false, 0, 0);

        Assert.Null(ProducedBatchValidator.Validate(TestRecordBatch.Create(), false, bounds with { IsAppendTime = true }, now: 5));
        Assert.Null(ProducedBatchValidator.Validate(TestRecordBatch.Create(timestamp: -1), false, bounds, now: 5));
        Assert.NotNull(ProducedBatchValidator.Validate(TestRecordBatch.Create(), false, bounds, now: 5));
    }

    [Fact]
    public void ABatchThatClaimsTheAppendTimeIsRefused()
    {
        var refusal = ProducedBatchValidator.Validate(TestRecordBatch.Create(attributes: 0x08), compactedTopic: false);

        Assert.NotNull(refusal);
        Assert.True(refusal.IsForTimestamps);
    }

    [Fact]
    public void AHeaderOverNoRecordsIsRefused()
    {
        // What tests of the produce path used to send: a header that counts one record over a records section of
        // zero bytes.
        var batch = new byte[100];
        TestRecordBatch.Create().AsSpan(0, KafkaConstants.RecordBatch.HeaderSize).CopyTo(batch);

        Assert.NotNull(ProducedBatchValidator.Validate(batch, compactedTopic: false));
    }
}
