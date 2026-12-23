namespace Kuestenlogik.Surgewave.Coordination.Transactions;

/// <summary>
/// Protocol-neutral contract for the transaction coordinator's wire-API surface: the producer /
/// transaction lifecycle (InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit,
/// EndTxn), the KIP-664 DescribeProducers introspection and the ListTransactions /
/// DescribeTransactions projections. The Kafka DTO conversion + wire envelope live in the
/// <c>TransactionApiHandler</c> adapter, so the coordinator references no Kafka type for these
/// methods (#59). Note the produce-hot-path helpers (ValidateProduceBatch / RecordTransactionalBatch)
/// stay concrete and are intentionally not part of this contract.
/// </summary>
public interface ITransactionCoordinator
{
    /// <summary>
    /// Gives a producer its id and a new epoch, which fences any older producer with the same transactional id.
    /// </summary>
    Task<InitProducerIdResult> InitProducerIdAsync(InitProducerIdCommand request, CancellationToken cancellationToken);

    /// <summary>Adds partitions to the transaction of the producer.</summary>
    Task<AddPartitionsToTxnResult> AddPartitionsToTxnAsync(AddPartitionsToTxnCommand request, CancellationToken cancellationToken);

    /// <summary>Adds the offsets of a group to the transaction of the producer.</summary>
    Task<AddOffsetsToTxnResult> AddOffsetsToTxnAsync(AddOffsetsToTxnCommand request, CancellationToken cancellationToken);

    /// <summary>Stores offsets that count once the transaction commits.</summary>
    Task<TxnOffsetCommitResult> TxnOffsetCommitAsync(TxnOffsetCommitCommand request, CancellationToken cancellationToken);

    /// <summary>Commits or aborts the transaction and writes its markers.</summary>
    Task<EndTxnResult> EndTxnAsync(EndTxnCommand request, CancellationToken cancellationToken);

    /// <summary>Lists the producers that have written to the given partitions.</summary>
    DescribeProducersResult DescribeProducers(DescribeProducersCommand request);

    /// <summary>Lists transactions with optional state / producer-id / duration / id-pattern filters.</summary>
    IReadOnlyList<TransactionListing> ListTransactions(
        IEnumerable<string>? statesFilter = null,
        IEnumerable<long>? producerIdFilter = null,
        long minDurationMs = -1,
        string? transactionalIdPattern = null);

    /// <summary>Describes the given transactions.</summary>
    IReadOnlyList<TransactionDescription> DescribeTransactions(IEnumerable<string> transactionalIds);
}
