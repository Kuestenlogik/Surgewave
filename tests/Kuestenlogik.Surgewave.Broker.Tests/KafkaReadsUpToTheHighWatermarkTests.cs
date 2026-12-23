using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// What a Kafka consumer is told of the end of a partition: up to where the replicas are, and with
/// <c>read_committed</c> up to the first transaction that is still open.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class KafkaReadsUpToTheHighWatermarkTests : IDisposable
{
    private const string Topic = "readable";
    private const short Transactional = 0x10;

    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-readable-").FullName;
    private readonly LogManager _logs;
    private readonly OffsetStore _offsets = OffsetStore.InMemory();
    private readonly TransactionIndex _transactions = new();
    private readonly DataApiHandler _handler;

    public KafkaReadsUpToTheHighWatermarkTests()
    {
        _logs = new LogManager(_directory, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        var config = new BrokerConfig();
        _handler = new DataApiHandler(
            config,
            _logs,
            new TransactionCoordinator(
                new ProducerStateManager(), _logs, _transactions, _offsets,
                Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog.InMemory(),
                NullLogger<TransactionCoordinator>.Instance),
            new QuotaManager(config.Quotas, NullLogger<QuotaManager>.Instance),
            new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance),
            aclAuthorizer: null, deduplicationManager: null, delayIndex: null, ttlIndex: null, metrics: null,
            NullLogger<DataApiHandler>.Instance);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        _logs.Dispose();
        _offsets.Dispose();
        Directory.Delete(_directory, recursive: true);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ARecordTheReplicasDoNotHaveIsNotServed(byte isolation)
    {
        var log = await CreateAsync();
        await log.AppendBatchAsync(TestRecordBatch.Create(2), Ct);
        log.HoldHighWatermark();
        await log.AppendBatchAsync(TestRecordBatch.Create(3), Ct);

        var fetched = await FetchAsync(0, isolation);
        Assert.Equal(2, fetched.HighWatermark);
        Assert.Equal(TestRecordBatch.Create(2).Length, fetched.RecordSet.Length);
        Assert.Equal(2, (await EndAsync(isolation)).Offset);

        // Past the high watermark and not past the end: nothing yet, and no error.
        var behind = await FetchAsync(2, isolation);
        Assert.Equal(ErrorCode.None, behind.ErrorCode);
        Assert.Equal(0, behind.RecordSet.Length);

        log.AdvanceHighWatermark(5);
        Assert.Equal(TestRecordBatch.Create(3).Length, (await FetchAsync(2, isolation)).RecordSet.Length);
        Assert.Equal(5, (await EndAsync(isolation)).Offset);
    }

    [Theory]
    [InlineData(5, ErrorCode.OffsetNotAvailable)]
    [InlineData(4, ErrorCode.LeaderNotAvailable)]
    public async Task ANewLeaderThatDoesNotKnowTheEndYetSaysSo(short version, ErrorCode expected)
    {
        var log = await CreateAsync();
        log.HoldHighWatermark();
        await log.AppendBatchAsync(TestRecordBatch.Create(2), Ct);
        log.Lead(4);

        Assert.Equal(expected, (await EndAsync(isolation: 0, version)).ErrorCode);

        log.AdvanceHighWatermark(2);
        var end = await EndAsync(isolation: 0, version);
        Assert.Equal((ErrorCode.None, 2), (end.ErrorCode, end.Offset));
    }

    [Fact]
    public async Task WithReadCommittedTheEndIsTheFirstOpenTransaction()
    {
        var log = await CreateAsync();
        await log.AppendBatchAsync(TestRecordBatch.Create(2), Ct);
        _transactions.RecordTransactionalBatch(Tp, producerId: 7, baseOffset: 2);
        await log.AppendBatchAsync(TestRecordBatch.Create(3, producerId: 7, producerEpoch: 0, baseSequence: 0, attributes: Transactional), Ct);

        Assert.Equal(2, (await EndAsync(isolation: 1)).Offset);
        Assert.Equal(5, (await EndAsync(isolation: 0)).Offset);
    }

    [Fact]
    public async Task AnAbortedTransactionLargerThanAFetchIsPassed()
    {
        var log = await CreateAsync();
        for (var i = 0; i < 20; i++)
        {
            var at = await log.AppendBatchAsync(
                TestRecordBatch.Create(1, producerId: 7, producerEpoch: 0, baseSequence: i, attributes: Transactional), Ct);
            _transactions.RecordTransactionalBatch(Tp, 7, at);
        }

        _transactions.AbortTransaction(7, [Tp], 20);
        await log.AppendBatchAsync(ControlBatchBuilder.BuildTransactionMarker(7, 0, KafkaConstants.ControlRecordType.Abort), Ct);
        await log.AppendBatchAsync(TestRecordBatch.Create(4), Ct);

        // Room for two of the batches.
        var fetched = await FetchAsync(0, isolation: 1, maxBytes: 2 * TestRecordBatch.Create(1).Length);

        Assert.Equal(TestRecordBatch.Create(4).Length, fetched.RecordSet.Length);
    }

    private async Task<IPartitionLog> CreateAsync()
    {
        await _logs.CreateTopicAsync(Topic, 1, cancellationToken: Ct);
        return _logs.GetOrCreateLog(Tp);
    }

    private async Task<FetchResponse.PartitionResponse> FetchAsync(long offset, byte isolation, int maxBytes = 1 << 20)
    {
        var response = (FetchResponse)await _handler.HandleAsync(
            new FetchRequest
            {
                ApiKey = ApiKey.Fetch, ApiVersion = 11, CorrelationId = 1, ClientId = "test", ReplicaId = -1,
                MaxWaitMs = 0, MinBytes = 1, MaxBytes = 1 << 20, IsolationLevel = isolation,
                Topics = [new FetchRequest.FetchTopic
                {
                    Topic = Topic,
                    Partitions = [new FetchRequest.FetchPartition { Partition = 0, FetchOffset = offset, MaxBytes = maxBytes }]
                }]
            },
            Context(), Ct);
        return response.Responses[0].Partitions[0];
    }

    private async Task<PartitionOffsetInfo> EndAsync(byte isolation, short version = 7)
    {
        var response = (ListOffsetsResponse)await _handler.HandleAsync(
            new ListOffsetsRequest
            {
                ApiKey = ApiKey.ListOffsets, ApiVersion = version, CorrelationId = 1, ClientId = "test", ReplicaId = -1,
                IsolationLevel = isolation,
                Topics = [new TopicPartitionTimestamp
                {
                    Topic = Topic,
                    Partitions = [new PartitionTimestamp { PartitionIndex = 0, Timestamp = -1 }]
                }]
            },
            Context(), Ct);
        return response.Topics[0].Partitions[0];
    }

    private static RequestContext Context() => new() { ConnectionState = new ConnectionState("test"), ClientId = "test" };
}
