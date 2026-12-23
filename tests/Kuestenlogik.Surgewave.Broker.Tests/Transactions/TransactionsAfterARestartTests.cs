using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.Transactions;

/// <summary>
/// A broker that starts again keeps the records of aborted and of open transactions from <c>read_committed</c> consumers,
/// and tells a batch that is sent again from a new one. It knew neither before: both were in memory alone.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class TransactionsAfterARestartTests : IDisposable
{
    private const string Topic = "restarted";
    private const short Transactional = KafkaConstants.Attributes.IsTransactionalBit;

    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-restarted-").FullName;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Fact]
    public async Task ReadCommittedLeavesOutTheSameRecordsAsBefore()
    {
        using (var broker = new Broker(_directory))
        {
            await broker.Logs.CreateTopicAsync(Topic, 1, cancellationToken: Ct);
            var log = broker.Logs.GetOrCreateLog(Tp);
            await broker.WriteAsync(producer: 7, sequence: 0);                      // 0, aborted at 2
            await log.AppendBatchAsync(Marker(7, KafkaConstants.ControlRecordType.Abort), Ct);
            await broker.WriteAsync(producer: 7, sequence: 2);                      // 3, committed at 5
            await log.AppendBatchAsync(Marker(7, KafkaConstants.ControlRecordType.Commit), Ct);
            await broker.WriteAsync(producer: 8, sequence: 0);                      // 6, open
            await log.AppendBatchAsync(TestRecordBatch.Create(1), Ct);              // 8
            await ExpectAsync(broker);
        }

        using var again = new Broker(_directory);
        await ExpectAsync(again);

        static async Task ExpectAsync(Broker broker)
        {
            var log = broker.Logs.GetOrCreateLog(Tp);
            Assert.Equal(6, broker.Transactions.GetLastStableOffset(Tp, log.HighWatermark));
            var batches = await log.ReadBatchesAsync(0, cancellationToken: Ct);
            var readable = broker.Transactions.FilterForReadCommitted(Tp, batches, log.HighWatermark);
            Assert.Equal([3L], readable.Select(b => System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(b)));
        }
    }

    [Fact]
    public async Task ABatchThatIsSentAgainIsKnown()
    {
        using (var broker = new Broker(_directory))
        {
            await broker.Logs.CreateTopicAsync(Topic, 1, cancellationToken: Ct);
            await broker.WriteAsync(producer: 7, sequence: 0);
            await broker.WriteAsync(producer: 7, sequence: 2);
        }

        using var again = new Broker(_directory);

        var check = again.Coordinator.ValidateProduceBatch(7, 0, 2, 1, Tp, partitionNeverWritten: false);
        Assert.Equal((ProduceSequenceStatus.DuplicateSequence, 2L), (check.Status, check.DuplicateBaseOffset));
        Assert.Equal(ProduceSequenceStatus.Ok, again.Coordinator.ValidateProduceBatch(7, 0, 4, 1, Tp, false).Status);
        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence, again.Coordinator.ValidateProduceBatch(7, 0, 9, 1, Tp, false).Status);
        Assert.Equal(ProduceSequenceStatus.InvalidProducerEpoch, FencedBy(again).Status);
    }

    [Fact]
    public async Task DescribeProducersNamesThoseThatWroteBefore()
    {
        using (var broker = new Broker(_directory))
        {
            await broker.Logs.CreateTopicAsync(Topic, 1, cancellationToken: Ct);
            await broker.WriteAsync(producer: 7, sequence: 0);
        }

        using var again = new Broker(_directory);

        var described = again.Coordinator.DescribeProducers(
            new DescribeProducersCommand([new DescribeProducersTopic(Topic, [0])]));
        var producer = Assert.Single(described.Topics[0].Partitions[0].ActiveProducers);
        Assert.Equal((7L, 1, 0L), (producer.ProducerId, producer.LastSequence, producer.CurrentTxnStartOffset));
        Assert.True(producer.LastTimestamp > 0);
    }

    // The log knows epoch 1 of the producer; a batch of epoch 0 comes from the instance before it.
    private static ProduceSequenceCheck FencedBy(Broker broker)
    {
        broker.Logs.GetOrCreateLog(Tp).AppendBatchAsync(
            TestRecordBatch.Create(1, producerId: 7, producerEpoch: 1, baseSequence: 0), Ct).AsTask().GetAwaiter().GetResult();
        return broker.Coordinator.ValidateProduceBatch(7, 0, 4, 1, Tp, partitionNeverWritten: false);
    }

    private static byte[] Marker(long producer, short type) => ControlBatchBuilder.BuildTransactionMarker(producer, 0, type);

    private sealed class Broker : IDisposable
    {
        private readonly OffsetStore _offsets = OffsetStore.InMemory();

        public Broker(string directory)
        {
            Logs = new LogManager(directory, FileLogSegmentFactory.Create());
            Transactions = new TransactionIndex(Logs);
            Coordinator = new TransactionCoordinator(
                new ProducerStateManager(), Logs, Transactions, _offsets,
                Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog.InMemory(), NullLogger<TransactionCoordinator>.Instance);
        }

        public LogManager Logs { get; }

        public TransactionIndex Transactions { get; }

        public TransactionCoordinator Coordinator { get; }

        public async Task WriteAsync(long producer, int sequence)
            => await Logs.GetOrCreateLog(Tp).AppendBatchAsync(
                TestRecordBatch.Create(2, producerId: producer, producerEpoch: 0, baseSequence: sequence, attributes: Transactional), Ct);

        public void Dispose()
        {
            Logs.Dispose();
            _offsets.Dispose();
        }
    }
}
