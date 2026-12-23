using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.Transactions;

/// <summary>
/// After a broker has failed, <c>__transaction_state</c> takes no record until the failed replica is out of the in-sync
/// set. A transaction ended in that time is completed afterwards, and has no marker before its outcome is recorded. It
/// stayed prepared for good, and its producer was answered CONCURRENT_TRANSACTIONS until the broker was restarted.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class OutcomeThatIsNotRecordedAtOnceTests : IAsyncDisposable
{
    private const string Id = "orders-tx";
    private static readonly TopicPartition Orders = new() { Topic = "orders", Partition = 0 };

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "surgewave-txn-outcome-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _log;
    private readonly Gate _state = new();
    private readonly Gate _markers = new();
    private readonly TransactionStateLog _stateLog;
    private readonly TransactionCoordinator _coordinator;
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public OutcomeThatIsNotRecordedAtOnceTests()
    {
        _log = new LogManager(_dir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _stateLog = new TransactionStateLog(
            _log, new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance), 3, NullLogger<TransactionStateLog>.Instance);
        _coordinator = new TransactionCoordinator(
            new ProducerStateManager(), _log, new TransactionIndex(), OffsetStore.InMemory(), _stateLog, NullLogger<TransactionCoordinator>.Instance);
        _stateLog.UseCommitGate(_state);
        _coordinator.JoinCluster(markerReplicator: null, _markers, remoteVerifier: null);
    }

    public async ValueTask DisposeAsync()
    {
        await _coordinator.DisposeAsync();
        _log.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Theory]
    [InlineData(TransactionVersion.Tv0, true)]
    [InlineData(TransactionVersion.Tv2, true)]
    [InlineData(TransactionVersion.Tv0, false)]
    [InlineData(TransactionVersion.Tv2, false)]
    public async Task AnEndedTransactionIsCompletedOnceItsOutcomeCanBeRecorded(TransactionVersion version, bool commit)
    {
        var end = await StartedAsync(version, commit);

        _state.Takes = false;
        Assert.Equal(TxnErrorStatus.CoordinatorNotAvailable, (await _coordinator.EndTxnAsync(end, _ct)).Status);
        await _coordinator.ExpireTransactionsAsync(DateTimeOffset.UtcNow, _ct);

        // Another coordinator would find it ongoing and could abort it: no marker may say otherwise yet.
        Assert.Equal(0, EndOfOrders());
        Assert.Equal(TxnErrorStatus.ConcurrentTransactions, (await _coordinator.EndTxnAsync(end, _ct)).Status);

        _state.Takes = true;
        await _coordinator.ExpireTransactionsAsync(DateTimeOffset.UtcNow, _ct);

        Assert.Equal(1, EndOfOrders());
        Assert.Equal(commit ? "CompleteCommit" : "CompleteAbort", StateOfTheTransaction());
        Assert.Equal(TxnErrorStatus.None, (await _coordinator.EndTxnAsync(end, _ct)).Status);
    }

    [Fact]
    public async Task ATransactionThatANewProducerAbortsIsCompletedOnceTheAbortCanBeRecorded()
    {
        await StartedAsync(TransactionVersion.Tv2, commit: true);

        _state.Takes = false;
        Assert.Equal(TxnErrorStatus.CoordinatorNotAvailable, (await _coordinator.InitProducerIdAsync(Init(), _ct)).Status);
        _state.Takes = true;
        Assert.Equal(TxnErrorStatus.ConcurrentTransactions, (await _coordinator.InitProducerIdAsync(Init(), _ct)).Status);
        await _coordinator.ExpireTransactionsAsync(DateTimeOffset.UtcNow, _ct);

        Assert.Equal(TxnErrorStatus.None, (await _coordinator.InitProducerIdAsync(Init(), _ct)).Status);
        Assert.Equal(1, EndOfOrders());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ATransactionWhoseClientWentAwayWhileItEndedIsCompleted(bool whileItsOutcomeWasRecorded)
    {
        var end = await StartedAsync(TransactionVersion.Tv2, commit: true);
        var gate = whileItsOutcomeWasRecorded ? _state : _markers;
        using var client = CancellationTokenSource.CreateLinkedTokenSource(_ct);

        gate.Holds = true;
        var ending = _coordinator.EndTxnAsync(end, client.Token);
        await gate.Reached.WaitAsync(TimeSpan.FromSeconds(30), _ct);
        await client.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ending);

        gate.Holds = false;
        await _coordinator.ExpireTransactionsAsync(DateTimeOffset.UtcNow, _ct);

        Assert.Equal("CompleteCommit", StateOfTheTransaction());
    }

    // A transaction with a partition in it, and what ends it.
    private async Task<EndTxnCommand> StartedAsync(TransactionVersion version, bool commit)
    {
        await _log.CreateTopicAsync(Orders.Topic, 1, cancellationToken: _ct);
        await _stateLog.StartLocalAsync(_ct);
        var producer = await _coordinator.InitProducerIdAsync(Init(), _ct);
        var added = await _coordinator.AddPartitionsToTxnAsync(new AddPartitionsToTxnCommand
        {
            TransactionalId = Id, ProducerId = producer.ProducerId, ProducerEpoch = producer.ProducerEpoch,
            Topics = [new AddPartitionsTopic(Orders.Topic, [Orders.Partition])],
        }, _ct);
        Assert.Equal(TxnErrorStatus.None, added.Topics[0].Partitions[0].Status);
        return new EndTxnCommand
        {
            TransactionalId = Id, ProducerId = producer.ProducerId, ProducerEpoch = producer.ProducerEpoch,
            Committed = commit, TransactionVersion = version,
        };
    }

    private static InitProducerIdCommand Init() => new()
    {
        TransactionalId = Id, TransactionTimeoutMs = 60_000, ProducerId = -1, ProducerEpoch = -1,
    };

    private long EndOfOrders() => _log.GetLog(Orders)!.NextOffset;

    private string StateOfTheTransaction() => Assert.Single(_coordinator.DescribeTransactions([Id])).State;

    // The replicas: they take a record, or do not, or keep the writer waiting.
    private sealed class Gate : IPartitionCommitGate
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool Takes { get; set; } = true;
        public bool Holds { get; set; }
        public Task Reached => _reached.Task;

        public bool CanAdmitDurableWrite(in TopicPartition partition) => true;

        public async ValueTask<bool> WaitForDurableCommitAsync(
            TopicPartition partition, long committedThroughOffset, TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (Holds)
            {
                _reached.TrySetResult();
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            return Takes;
        }
    }
}
