using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A produced batch is checked against what its header says of its records, and its records are checked, before it
/// is appended (#323).
/// </summary>
/// <remarks>
/// The produce path took a batch for its frame, its codec and its checksum. A client could write a control batch —
/// a transaction's commit or abort marker — or records whose offset deltas are out of order, and the broker appended
/// them: readers of the log compute a record's offset from its delta. Kafka's LogValidator refuses both with
/// INVALID_RECORD and names the records at fault.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class ProduceRecordValidationTests : IAsyncLifetime
{
    private const string Topic = "validated";
    private const string Compacted = "validated-compacted";
    private const long ProducerId = 7;

    private readonly BrokerConfig _config = new();
    private readonly string _dataDir;
    private readonly LogManager _logManager;
    private readonly OffsetStore _offsetStore;
    private readonly DataApiHandler _handler;

    public ProduceRecordValidationTests()
    {
        _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-recordvalidation-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_dataDir);
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);

        var config = _config;
        _offsetStore = OffsetStore.InMemory();
        var transactionCoordinator = new TransactionCoordinator(
            new ProducerStateManager(), _logManager, new TransactionIndex(), _offsetStore,
            Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog.InMemory(),
            NullLogger<TransactionCoordinator>.Instance);

        _handler = new DataApiHandler(
            config, _logManager, transactionCoordinator,
            new QuotaManager(config.Quotas, NullLogger<QuotaManager>.Instance),
            new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance),
            aclAuthorizer: null, deduplicationManager: null, delayIndex: null, ttlIndex: null,
            metrics: null, NullLogger<DataApiHandler>.Instance);
    }

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(Topic, 1, cancellationToken: ct);
        await _logManager.CreateTopicAsync(
            Compacted, 1, config: new Dictionary<string, string> { ["cleanup.policy"] = "compact" }, cancellationToken: ct);
    }

    public ValueTask DisposeAsync()
    {
        _logManager.Dispose();
        _offsetStore.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task ATimestampOutsideTheBrokersOrTheTopicsBoundIsRefused_WithTheRecord()
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        const long hour = 3_600_000;
        _config.LogMessageTimestampAfterMaxMs = hour;
        var inTwoHours = TestRecordBatch.Create(2, timestamp: now, timestampDeltaOf: i => i * 2 * hour);

        var refused = await ProduceAsync(Topic, inTwoHours);

        Assert.Equal(ErrorCode.InvalidTimestamp, refused.ErrorCode);
        Assert.Equal(1, Assert.Single(refused.RecordErrors).Item1);
        Assert.Equal("One or more records have been rejected due to invalid timestamp", refused.ErrorMessage);
        Assert.Equal(0, NextOffset(Topic));

        // The topic's own bound goes before the broker's, in both directions.
        await SetAsync(TimestampRules.AfterMaxConfig, (3 * hour).ToString(System.Globalization.CultureInfo.InvariantCulture));
        await SetAsync(TimestampRules.BeforeMaxConfig, hour.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(ErrorCode.None, (await ProduceAsync(Topic, inTwoHours)).ErrorCode);
        Assert.Equal(ErrorCode.InvalidTimestamp, (await ProduceAsync(Topic, TestRecordBatch.Create(timestamp: now - (2 * hour)))).ErrorCode);
    }

    [Theory]
    [InlineData(KafkaConstants.Compression.None)]
    [InlineData(KafkaConstants.Compression.Zstd)]
    public async Task ATopicWithLogAppendTimeHasItsBatchesStamped(int compression)
    {
        var ct = TestContext.Current.CancellationToken;
        await SetAsync(TimestampRules.BeforeMaxConfig, "1000");
        await SetAsync(TimestampRules.TypeConfig, "LogAppendTime");
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        // Too old for the bound, which does not apply: the producer's timestamps are not kept.
        var partition = await ProduceAsync(Topic, TestRecordBatch.Create(3, compression: compression, timestampDeltaOf: i => i * 100));

        Assert.Equal(ErrorCode.None, partition.ErrorCode);
        Assert.InRange(partition.LogAppendTimeMs, before, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        var log = _logManager.GetLog(new TopicPartition { Topic = Topic, Partition = 0 })!;
        var stored = Assert.Single(await log.ReadBatchesAsync(0, cancellationToken: ct));
        Assert.True(RecordBatchValidator.ValidateCrc(stored, out _, out _));
        Assert.True(RecordTimestamps.IsAppendTime(stored));
        var records = new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance).ParseRecordBatch(stored);
        Assert.Equal(3, records.Count);
        Assert.All(records, r => Assert.Equal(partition.LogAppendTimeMs, r.Timestamp));
        Assert.All(RecordBatchBrowser.Parse(stored).Records, r => Assert.Equal(partition.LogAppendTimeMs, r.TimestampMs));
        Assert.Equal(0, log.FindOffsetByTimestamp(before));

        // Back to the producer's time, for what is appended from now on.
        await SetAsync(TimestampRules.TypeConfig, "CreateTime");
        await SetAsync(TimestampRules.BeforeMaxConfig, "");
        Assert.Equal(-1, (await ProduceAsync(Topic, TestRecordBatch.Create())).LogAppendTimeMs);
    }

    [Fact]
    public async Task ACorruptBatchIsRefusedWhereItWouldBeStampedToo()
    {
        await SetAsync(TimestampRules.TypeConfig, "LogAppendTime");
        var batch = TestRecordBatch.Create();
        batch[KafkaConstants.RecordBatch.CrcOffset] ^= 0xFF;

        Assert.Equal(ErrorCode.CorruptMessage, (await ProduceAsync(Topic, batch)).ErrorCode);
    }

    private async Task SetAsync(string config, string value)
        => Assert.True(await _logManager.UpdateTopicConfigAsync(
            Topic, new Dictionary<string, string> { [config] = value }, cancellationToken: TestContext.Current.CancellationToken));

    [Fact]
    public async Task ABatchAsAProducerWritesItIsAppended()
    {
        var partition = await ProduceAsync(Topic, TestRecordBatch.Create(3));

        Assert.Equal(ErrorCode.None, partition.ErrorCode);
        Assert.Empty(partition.RecordErrors);
        Assert.Null(partition.ErrorMessage);
        Assert.Equal(3, NextOffset(Topic));
    }

    [Fact]
    public async Task AControlBatchFromAClientIsRefusedAndNotAppended()
    {
        var partition = await ProduceAsync(
            Topic, TestRecordBatch.Create(producerId: ProducerId, producerEpoch: 0, baseSequence: 0, attributes: 0x20));

        Assert.Equal(ErrorCode.InvalidRecord, partition.ErrorCode);
        Assert.Equal(-1, partition.BaseOffset);
        Assert.Contains("control records", partition.ErrorMessage, StringComparison.Ordinal);
        Assert.Equal(0, NextOffset(Topic));
    }

    [Fact]
    public async Task RecordsWithOffsetDeltasOutOfOrderAreRefusedByTheirIndex()
    {
        // Records 1 and 2 swapped: the header counts three records and spans three offsets, as it should.
        var partition = await ProduceAsync(Topic, TestRecordBatch.Create(3, offsetDeltaOf: i => i switch { 1 => 2, 2 => 1, _ => i }));

        Assert.Equal(ErrorCode.InvalidRecord, partition.ErrorCode);
        Assert.Equal([1, 2], partition.RecordErrors.Select(e => e.BatchIndex));
        Assert.NotNull(partition.ErrorMessage);
        Assert.Equal(0, NextOffset(Topic));
    }

    [Fact]
    public async Task ARecordWithoutAKeyIsRefusedOnACompactedTopic()
    {
        var batch = TestRecordBatch.Create(2, withKeys: false);

        Assert.Equal(ErrorCode.None, (await ProduceAsync(Topic, batch)).ErrorCode);
        var partition = await ProduceAsync(Compacted, batch);

        Assert.Equal(ErrorCode.InvalidRecord, partition.ErrorCode);
        Assert.Equal([0, 1], partition.RecordErrors.Select(e => e.BatchIndex));
        Assert.Equal(0, NextOffset(Compacted));
    }

    [Fact]
    public async Task ARefusedBatchDoesNotAdvanceItsProducersSequence()
    {
        // The same sequence comes again with the batch put right. Had the refused one counted, the producer would be
        // told its sequence is out of order, which ends it.
        var refused = await ProduceAsync(
            Topic, TestRecordBatch.Create(2, producerId: ProducerId, producerEpoch: 0, baseSequence: 0, offsetDeltaOf: i => i + 5));
        var taken = await ProduceAsync(
            Topic, TestRecordBatch.Create(2, producerId: ProducerId, producerEpoch: 0, baseSequence: 0));

        Assert.Equal(ErrorCode.InvalidRecord, refused.ErrorCode);
        Assert.Equal(ErrorCode.None, taken.ErrorCode);
        Assert.Equal(0, taken.BaseOffset);
    }

    [Fact]
    public void TheRecordErrorsAreWrittenIntoTheResponseFromVersion8()
    {
        var response = new ProduceResponse
        {
            CorrelationId = 1,
            ApiVersion = 8,
            ThrottleTimeMs = 0,
            Responses =
            [
                new ProduceResponse.TopicProduceResponse
                {
                    Name = Topic,
                    PartitionResponses =
                    [
                        new ProduceResponse.PartitionProduceResponse
                        {
                            Index = 0,
                            ErrorCode = ErrorCode.InvalidRecord,
                            BaseOffset = -1,
                            RecordErrors = [(1, "first"), (2, "second")],
                            ErrorMessage = "two records",
                        },
                    ],
                },
            ],
        };
        using var writer = new KafkaProtocolWriter();
        response.WriteTo(writer);
        var reader = new KafkaProtocolReader(writer.ToArray());

        reader.ReadInt32(); // correlation id
        Assert.Equal(1, reader.ReadInt32()); // topics
        Assert.Equal(Topic, reader.ReadString());
        Assert.Equal(1, reader.ReadInt32()); // partitions
        Assert.Equal(0, reader.ReadInt32());
        Assert.Equal((short)ErrorCode.InvalidRecord, reader.ReadInt16());
        reader.ReadInt64(); // base offset
        reader.ReadInt64(); // log append time
        reader.ReadInt64(); // log start offset
        Assert.Equal(2, reader.ReadInt32());
        Assert.Equal(1, reader.ReadInt32());
        Assert.Equal("first", reader.ReadString());
        Assert.Equal(2, reader.ReadInt32());
        Assert.Equal("second", reader.ReadString());
        Assert.Equal("two records", reader.ReadString());
    }

    private long NextOffset(string topic)
        => _logManager.GetLog(new TopicPartition { Topic = topic, Partition = 0 })?.NextOffset ?? 0;

    private async Task<ProduceResponse.PartitionProduceResponse> ProduceAsync(string topic, ReadOnlyMemory<byte> records)
    {
        var request = new ProduceRequest
        {
            ApiKey = ApiKey.Produce,
            ApiVersion = 9,
            CorrelationId = 1,
            ClientId = "validation",
            RequiredAcks = 1,
            TimeoutMs = 30_000,
            TopicData =
            [
                new ProduceRequest.TopicProduceData
                {
                    Name = topic,
                    PartitionData = [new ProduceRequest.PartitionProduceData { Index = 0, Records = records }],
                },
            ],
        };

        var response = Assert.IsType<ProduceResponse>(await _handler.HandleAsync(
            request,
            new RequestContext { ConnectionState = new ConnectionState("validation"), ClientId = "validation" },
            CancellationToken.None));
        return response.Responses[0].PartitionResponses[0];
    }
}
