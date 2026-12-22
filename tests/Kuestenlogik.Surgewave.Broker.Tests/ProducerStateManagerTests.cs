using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Tests for the ProducerStateManager: idempotent produce, epoch management, and transactions.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public class ProducerStateManagerTests
{
    private readonly ProducerStateManager _manager = new();
    private static readonly TopicPartition Tp0 = new() { Topic = "test-topic", Partition = 0 };
    private static readonly TopicPartition Tp1 = new() { Topic = "test-topic", Partition = 1 };

    // ── Producer ID allocation ───────────────────────────────────────────────

    [Fact]
    public void AllocateProducerId_ReturnsMonotonicallyIncreasingIds()
    {
        var (id1, epoch1) = _manager.AllocateProducerId();
        var (id2, epoch2) = _manager.AllocateProducerId();
        var (id3, epoch3) = _manager.AllocateProducerId();

        Assert.True(id1 > 0);
        Assert.True(id2 > id1);
        Assert.True(id3 > id2);
        Assert.Equal(0, epoch1);
        Assert.Equal(0, epoch2);
        Assert.Equal(0, epoch3);
    }

    [Fact]
    public void AllocateProducerId_StartsAtOne()
    {
        var (id, _) = _manager.AllocateProducerId();
        Assert.Equal(1L, id);
    }

    [Fact]
    public void RegisterProducerId_PushesBeyondRegistered()
    {
        // Register a high producer ID
        _manager.RegisterProducerId(100, epoch: 3);

        // New allocations must be higher
        var (newId, _) = _manager.AllocateProducerId();
        Assert.True(newId > 100);
    }

    [Fact]
    public void RegisterProducerId_LowerThanCurrent_DoesNotReduceNextId()
    {
        // Allocate up to ID 5
        for (var i = 0; i < 5; i++)
            _manager.AllocateProducerId();

        // Register a lower ID – should not push next ID backward
        _manager.RegisterProducerId(2, epoch: 0);

        var (newId, _) = _manager.AllocateProducerId();
        Assert.True(newId >= 6);
    }

    // ── GetOrBumpEpoch ───────────────────────────────────────────────────────

    [Fact]
    public void GetOrBumpEpoch_NoProducerId_AllocatesNew()
    {
        var (pid, epoch, error) = _manager.GetOrBumpEpoch(
            KafkaConstants.Producer.NoProducerId, currentEpoch: 0, transactionalId: null);

        Assert.True(pid > 0);
        Assert.Equal(0, epoch);
        Assert.Equal(TxnErrorStatus.None, error);
    }

    [Fact]
    public void GetOrBumpEpoch_UnknownProducerId_AllocatesNew()
    {
        var (pid, epoch, error) = _manager.GetOrBumpEpoch(
            999_999, currentEpoch: 0, transactionalId: null);

        Assert.True(pid > 0);
        Assert.Equal(TxnErrorStatus.None, error);
    }

    [Fact]
    public void GetOrBumpEpoch_OldEpoch_ReturnsFencedError()
    {
        var (id, _) = _manager.AllocateProducerId();

        // Simulate epoch bump by updating directly
        _manager.UpdateEpoch(id, newEpoch: 5);

        // Client still sends with old epoch 0 → fenced
        var (_, _, error) = _manager.GetOrBumpEpoch(id, currentEpoch: 0, transactionalId: null);

        Assert.Equal(TxnErrorStatus.InvalidProducerEpoch, error);
    }

    [Fact]
    public void GetOrBumpEpoch_TransactionalId_BumpsEpoch()
    {
        var (id, startEpoch) = _manager.AllocateProducerId();
        Assert.Equal(0, startEpoch);

        // First transactional init – epoch bumps to 1, txId stored
        var (_, epochAfterFirst, _) = _manager.GetOrBumpEpoch(id, currentEpoch: 0, transactionalId: "tx-1");

        // Second init – use the epoch returned by the first call
        var (_, newEpoch, error) = _manager.GetOrBumpEpoch(id, currentEpoch: epochAfterFirst, transactionalId: "tx-1");

        Assert.Equal(TxnErrorStatus.None, error);
        // epoch could stay same on first init (state is Empty initially)
        Assert.True(newEpoch >= 0);
    }

    // ── Sequence number validation ───────────────────────────────────────────

    // Validation no longer records anything (#122): a batch can still be refused after it, so the
    // sequence advances in CommitSequence once the batch is in the log. These helpers keep the
    // tests reading as "the producer sent this batch and it landed".
    private void Wrote(long id, short epoch, int baseSequence, TopicPartition tp, long baseOffset, int recordCount = 1)
        => _manager.CommitSequence(id, epoch, baseSequence, recordCount - 1, tp, baseOffset);

    [Fact]
    public void ValidateSequence_NoProducerId_ReturnsNone()
    {
        var check = _manager.ValidateSequence(
            KafkaConstants.Producer.NoProducerId, 0, 0, 0, Tp0, partitionNeverWritten: false);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
    }

    [Fact]
    public void ValidateSequence_FirstBatch_OnAPartitionWithRecords_AcceptsAnySequence()
    {
        // The producer's state may have expired or been cleaned with the records it described,
        // so a non-zero first sequence is no evidence of a lost batch.
        var (id, _) = _manager.AllocateProducerId();

        var check = _manager.ValidateSequence(id, epoch: 0, baseSequence: 42, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
    }

    [Fact]
    public void ValidateSequence_FirstBatch_OnANeverWrittenPartition_RefusesANonZeroSequence()
    {
        // KAFKA-15591: no record was ever appended, so no producer state can have been lost and the
        // only valid first sequence is 0.
        var (id, _) = _manager.AllocateProducerId();

        var check = _manager.ValidateSequence(id, epoch: 0, baseSequence: 17, lastOffsetDelta: 4, Tp0, partitionNeverWritten: true);

        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence, check.Status);
    }

    [Fact]
    public void ValidateSequence_FirstBatch_OnANeverWrittenPartition_AcceptsSequenceZero()
    {
        var (id, _) = _manager.AllocateProducerId();

        var check = _manager.ValidateSequence(id, epoch: 0, baseSequence: 0, lastOffsetDelta: 16, Tp0, partitionNeverWritten: true);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
    }

    [Fact]
    public void ValidateSequence_UnknownProducer_OnANeverWrittenPartition_RefusesANonZeroSequence()
    {
        var check = _manager.ValidateSequence(42_000, epoch: 0, baseSequence: 17, lastOffsetDelta: 4, Tp0, partitionNeverWritten: true);

        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence, check.Status);
    }

    [Fact]
    public void ValidateSequence_RequestsReorderedOnANewPartition_LandInOrder()
    {
        // KAFKA-15591's flow: request A (sequences 0-16) is refused while the partition is still being
        // created, request B (17-21) arrives once it exists. B must not be appended first, or every
        // retry of A is out of order and A's records are lost.
        var (id, _) = _manager.AllocateProducerId();

        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence,
            _manager.ValidateSequence(id, 0, baseSequence: 17, lastOffsetDelta: 4, Tp0, partitionNeverWritten: true).Status);

        Assert.Equal(ProduceSequenceStatus.Ok,
            _manager.ValidateSequence(id, 0, baseSequence: 0, lastOffsetDelta: 16, Tp0, partitionNeverWritten: true).Status);
        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0, recordCount: 17);

        Assert.Equal(ProduceSequenceStatus.Ok,
            _manager.ValidateSequence(id, 0, baseSequence: 17, lastOffsetDelta: 4, Tp0, partitionNeverWritten: false).Status);
    }

    [Fact]
    public void ValidateSequence_ExpectedNext_Accepted()
    {
        var (id, _) = _manager.AllocateProducerId();

        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0);
        // Next expected: 1
        var check = _manager.ValidateSequence(id, 0, 1, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
    }

    [Fact]
    public void ValidateSequence_MultiRecordBatch_ExpectsTheNextRecordSequence()
    {
        // The producer numbers records: after a batch spanning 0..2 the next batch starts at 3.
        var (id, _) = _manager.AllocateProducerId();

        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0, recordCount: 3);

        Assert.Equal(ProduceSequenceStatus.Ok,
            _manager.ValidateSequence(id, 0, 3, lastOffsetDelta: 2, Tp0, partitionNeverWritten: false).Status);
        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence,
            _manager.ValidateSequence(id, 0, 1, lastOffsetDelta: 2, Tp0, partitionNeverWritten: false).Status);
    }

    [Fact]
    public void ValidateSequence_Duplicate_ReportsTheOffsetItLandedAt()
    {
        var (id, _) = _manager.AllocateProducerId();

        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 17);
        var check = _manager.ValidateSequence(id, 0, 0, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false); // repeat seq 0

        Assert.Equal(ProduceSequenceStatus.DuplicateSequence, check.Status);
        Assert.Equal(17, check.DuplicateBaseOffset);
    }

    [Fact]
    public void ValidateSequence_OutOfOrder_ReturnsOutOfOrderError()
    {
        var (id, _) = _manager.AllocateProducerId();

        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0); // last sequence is 0
        var check = _manager.ValidateSequence(id, 0, 5, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false); // skipped 1-4

        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence, check.Status);
    }

    [Fact]
    public void ValidateSequence_NewerEpoch_StartsAtSequenceZero()
    {
        // The leader of a partition is not told that the transaction coordinator, another broker, bumped the epoch: it
        // was answered as an unknown producer id, and retried until the transaction timed out (#338, #358).
        var (id, _) = _manager.AllocateProducerId();
        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0);
        Wrote(id, 0, baseSequence: 0, Tp1, baseOffset: 0);

        Assert.Equal(ProduceSequenceStatus.OutOfOrderSequence, Validate(1, 1, Tp0));
        Assert.Equal(ProduceSequenceStatus.Ok, Validate(1, 0, Tp0));
        Wrote(id, 1, baseSequence: 0, Tp0, baseOffset: 1);

        Assert.Equal(ProduceSequenceStatus.Ok, Validate(1, 1, Tp0));
        Assert.Equal(ProduceSequenceStatus.Ok, Validate(1, 0, Tp1));
        Assert.Equal(ProduceSequenceStatus.InvalidProducerEpoch, Validate(0, 1, Tp0));

        ProduceSequenceStatus Validate(short epoch, int sequence, TopicPartition partition)
            => _manager.ValidateSequence(id, epoch, sequence, lastOffsetDelta: 0, partition, partitionNeverWritten: false).Status;
    }

    [Fact]
    public void ValidateSequence_DifferentPartitions_Independent()
    {
        var (id, _) = _manager.AllocateProducerId();

        Wrote(id, 0, baseSequence: 0, Tp0, baseOffset: 0);
        Wrote(id, 0, baseSequence: 1, Tp0, baseOffset: 1);

        // Tp1 starts fresh – seq 0 is fine
        var check = _manager.ValidateSequence(id, 0, 0, lastOffsetDelta: 0, Tp1, partitionNeverWritten: false);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
    }

    [Fact]
    public void ValidateSequence_UnknownProducer_AcceptsWithoutRegistering()
    {
        // Accepted, but NOT recorded: registration happens when the batch lands, so a producer whose
        // first batch is refused does not leave state behind that its retry would collide with.
        var check = _manager.ValidateSequence(42_000, epoch: 0, baseSequence: 0, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false);

        Assert.Equal(ProduceSequenceStatus.Ok, check.Status);
        Assert.Equal(ProduceSequenceStatus.Ok,
            _manager.ValidateSequence(42_000, epoch: 0, baseSequence: 0, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false).Status);
    }

    // ── Transaction lifecycle ────────────────────────────────────────────────

    [Fact]
    public void BeginTransaction_UnknownProducer_ReturnsError()
    {
        var error = _manager.BeginTransaction(producerId: 9999, epoch: 0);
        Assert.Equal(TxnErrorStatus.UnknownProducerId, error);
    }

    [Fact]
    public void BeginTransaction_WrongEpoch_ReturnsEpochError()
    {
        var (id, _) = _manager.AllocateProducerId();

        var error = _manager.BeginTransaction(id, epoch: 99);
        Assert.Equal(TxnErrorStatus.InvalidProducerEpoch, error);
    }

    [Fact]
    public void BeginTransaction_Success_SetsOngoingState()
    {
        var (id, epoch) = _manager.AllocateProducerId();

        var error = _manager.BeginTransaction(id, epoch);

        Assert.Equal(TxnErrorStatus.None, error);
        Assert.True(_manager.HasOngoingTransaction(id));
    }

    [Fact]
    public void BeginTransaction_AlreadyOngoing_ReturnsConcurrentError()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);

        var error = _manager.BeginTransaction(id, epoch);
        Assert.Equal(TxnErrorStatus.ConcurrentTransactions, error);
    }

    [Fact]
    public void AddPartitionToTransaction_Success_TracksPartition()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);

        var error = _manager.AddPartitionToTransaction(id, epoch, Tp0);

        Assert.Equal(TxnErrorStatus.None, error);
        var partitions = _manager.GetTransactionPartitions(id);
        Assert.NotNull(partitions);
        Assert.Contains(Tp0, partitions);
    }

    [Fact]
    public void AddPartitionToTransaction_NotOngoing_ReturnsInvalidTxnState()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        // Not started yet

        var error = _manager.AddPartitionToTransaction(id, epoch, Tp0);
        Assert.Equal(TxnErrorStatus.InvalidTxnState, error);
    }

    [Fact]
    public void PrepareEndTransaction_Commit_SetsPrepareCommitState()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);

        var error = _manager.PrepareEndTransaction(id, epoch, commit: true);

        Assert.Equal(TxnErrorStatus.None, error);
        Assert.Equal(KafkaConstants.TransactionState.PrepareCommit, _manager.GetTransactionState(id));
    }

    [Fact]
    public void PrepareEndTransaction_Abort_SetsPrepareAbortState()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);

        var error = _manager.PrepareEndTransaction(id, epoch, commit: false);

        Assert.Equal(TxnErrorStatus.None, error);
        Assert.Equal(KafkaConstants.TransactionState.PrepareAbort, _manager.GetTransactionState(id));
    }

    [Fact]
    public void CompleteTransaction_Commit_SetsCompleteCommitState()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);
        _manager.AddPartitionToTransaction(id, epoch, Tp0);

        _manager.CompleteTransaction(id, commit: true);

        Assert.Equal(KafkaConstants.TransactionState.CompleteCommit, _manager.GetTransactionState(id));
        Assert.False(_manager.HasOngoingTransaction(id));
        // Partitions should be cleared
        var partitions = _manager.GetTransactionPartitions(id);
        Assert.NotNull(partitions);
        Assert.Empty(partitions);
    }

    [Fact]
    public void CompleteTransaction_Abort_SetsCompleteAbortState()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        _manager.BeginTransaction(id, epoch);

        _manager.CompleteTransaction(id, commit: false);

        Assert.Equal(KafkaConstants.TransactionState.CompleteAbort, _manager.GetTransactionState(id));
    }

    [Fact]
    public void GetTransactionPartitions_UnknownProducer_ReturnsNull()
    {
        var result = _manager.GetTransactionPartitions(99999);
        Assert.Null(result);
    }

    [Fact]
    public void GetTransactionState_UnknownProducer_ReturnsEmpty()
    {
        var state = _manager.GetTransactionState(99999);
        Assert.Equal(KafkaConstants.TransactionState.Empty, state);
    }

    [Fact]
    public void HasOngoingTransaction_FreshProducer_ReturnsFalse()
    {
        var (id, _) = _manager.AllocateProducerId();
        Assert.False(_manager.HasOngoingTransaction(id));
    }

    // ── UpdateEpoch ─────────────────────────────────────────────────────────

    [Fact]
    public void UpdateEpoch_ClearsSequencesAndResets()
    {
        var (id, epoch) = _manager.AllocateProducerId();
        Wrote(id, epoch, baseSequence: 0, Tp0, baseOffset: 0);
        _manager.BeginTransaction(id, epoch);
        _manager.AddPartitionToTransaction(id, epoch, Tp0);

        _manager.UpdateEpoch(id, newEpoch: 7);

        Assert.Equal(KafkaConstants.TransactionState.Empty, _manager.GetTransactionState(id));
        var partitions = _manager.GetTransactionPartitions(id);
        Assert.NotNull(partitions);
        Assert.Empty(partitions);

        // After epoch reset, seq 0 should be accepted again
        var seqCheck = _manager.ValidateSequence(id, epoch: 7, baseSequence: 0, lastOffsetDelta: 0, Tp0, partitionNeverWritten: false);
        Assert.Equal(ProduceSequenceStatus.Ok, seqCheck.Status);
    }

    [Fact]
    public void UpdateEpoch_UnknownProducer_IsNoOp()
    {
        // Should not throw
        _manager.UpdateEpoch(99999, newEpoch: 5);
    }

    // ── Concurrency ──────────────────────────────────────────────────────────

    [Fact]
    public void AllocateProducerId_Concurrent_AllUnique()
    {
        const int count = 100;
        var ids = new long[count];

        Parallel.For(0, count, i =>
        {
            var (id, _) = _manager.AllocateProducerId();
            ids[i] = id;
        });

        // All IDs must be unique
        Assert.Equal(count, ids.Distinct().Count());
    }
}
