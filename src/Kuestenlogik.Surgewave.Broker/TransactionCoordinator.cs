using Kuestenlogik.Surgewave.Broker.Coordination;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Microsoft.Extensions.Logging;
using TransactionState = Kuestenlogik.Surgewave.Core.KafkaConstants.TransactionState;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Coordinates transactions for transactional producers.
/// Manages transaction state and implements the protocol-neutral <see cref="ITransactionCoordinator"/>
/// wire-API surface (#59); the Kafka DTO conversion lives in the <c>TransactionApiHandler</c> adapter.
/// The produce-hot-path helpers (<see cref="ValidateProduceBatch"/> / <see cref="RecordTransactionalBatch"/>)
/// are protocol-neutral (b2): the former returns <c>ProduceSequenceStatus</c>, the latter takes
/// only neutral types; the Kafka Produce handler maps to the wire error code at the boundary.
/// </summary>
public sealed class TransactionCoordinator : IAsyncDisposable, ITransactionCoordinator, IProduceTransactionCoordinator, ITransactionMarkerSink,
    ITransactionPartitionVerifier
{
    private readonly ProducerStateManager _producerStateManager;
    private readonly TransactionIndex _transactionIndex;
    private readonly OffsetStore _offsetStore;
    private readonly ILogger<TransactionCoordinator> _logger;
    private readonly LogManager _logManager;
    private readonly ConcurrentDictionary<string, TransactionMetadata> _transactionsByTxnId = new();
    private readonly TransactionMarkerChannel _markers;
    private readonly TransactionStateLog _stateLog;
    private readonly TransactionTimeoutManager _timeoutManager;

    private int _coordinatorEpoch;

    // The coordinator of a transactional id on another broker, asked by this broker as the leader of a partition the
    // transaction writes to (#197). Null on a broker on its own, which coordinates every id.
    private ITransactionPartitionVerifier? _remoteVerifier;

    /// <summary>Creates the transaction coordinator.</summary>
    public TransactionCoordinator(
        ProducerStateManager producerStateManager,
        LogManager logManager,
        TransactionIndex transactionIndex,
        OffsetStore offsetStore,
        TransactionStateLog stateLog,
        ILogger<TransactionCoordinator> logger)
    {
        _producerStateManager = producerStateManager;
        _transactionIndex = transactionIndex;
        _offsetStore = offsetStore;
        _logger = logger;
        _logManager = logManager;

        _markers = new TransactionMarkerChannel(logManager, this, logger);

        // The transactions of the partitions of __transaction_state this broker leads (#197): taken over when a
        // partition has been read, let go when another broker leads it.
        _stateLog = stateLog;
        _stateLog.Attach(LoadPartition, UnloadPartition);

        // Start timeout manager: aborts expired transactions and finishes prepared ones
        _timeoutManager = new TransactionTimeoutManager(ExpireTransactionsAsync, logger);
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await _timeoutManager.DisposeAsync();
    }

    /// <summary>
    /// #72 Inc7 — the coordinator epoch used to fence stale WriteTxnMarkers on the inter-broker wire.
    /// Set by the controller wiring; defaults to 0.
    /// </summary>
    public int CoordinatorEpoch
    {
        get => _coordinatorEpoch;
        set => _coordinatorEpoch = value;
    }

    /// <summary>
    /// Joins the coordinator to the cluster (#197), once during startup before it serves requests: markers go to the
    /// leaders of the transaction's partitions through <paramref name="markerReplicator"/>, a marker this broker writes
    /// counts once <paramref name="commitGate"/> says it is replicated, and a partition this broker leads is verified
    /// with the transactional id's coordinator through <paramref name="remoteVerifier"/> when that is another broker.
    /// </summary>
    public void JoinCluster(
        ITransactionMarkerReplicator? markerReplicator,
        Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate? commitGate,
        ITransactionPartitionVerifier? remoteVerifier)
    {
        _markers.Replicator = markerReplicator;
        _markers.CommitGate = commitGate;
        _remoteVerifier = remoteVerifier;
    }

    /// <summary>
    /// Get the TransactionIndex for fetch filtering.
    /// </summary>
    public TransactionIndex TransactionIndex => _transactionIndex;

    /// <summary>
    /// Filters record batches for READ_COMMITTED isolation. Forwards to the concrete
    /// <see cref="TransactionIndex"/> so the neutral <see cref="IProduceTransactionCoordinator"/>
    /// keeps that type off the data-plane handler's surface (#59 b4-tier2).
    /// </summary>
    public List<byte[]> FilterForReadCommitted(TopicPartition partition, List<byte[]> batches, long highWatermark)
        => _transactionIndex.FilterForReadCommitted(partition, batches, highWatermark);

    /// <inheritdoc/>
    public long GetLastStableOffset(TopicPartition partition, long highWatermark)
        => _transactionIndex.GetLastStableOffset(partition, highWatermark);

    /// <summary>
    /// Filters record batches for READ_UNCOMMITTED isolation. Forwards to the concrete
    /// <see cref="TransactionIndex"/>.
    /// </summary>
    public List<byte[]> FilterForReadUncommitted(List<byte[]> batches)
        => _transactionIndex.FilterForReadUncommitted(batches);

    /// <summary>
    /// Commits the producer's transaction across the given partitions (inter-broker
    /// WriteTxnMarkers path). Forwards to the concrete <see cref="TransactionIndex"/> so the
    /// neutral <see cref="ITransactionMarkerSink"/> keeps that type off the moved handler (#59 b5).
    /// </summary>
    /// <remarks>
    /// A marker in a partition of <c>__consumer_offsets</c> also completes the transactional offset commits of the
    /// producer there (#197).
    /// </remarks>
    public void CommitTransaction(long producerId, IEnumerable<TopicPartition> partitions, long commitOffset)
    {
        var marked = partitions as IReadOnlyCollection<TopicPartition> ?? [.. partitions];
        _transactionIndex.CommitTransaction(producerId, marked, commitOffset);
        CompleteOffsetCommits(producerId, marked, commit: true);
    }

    /// <summary>
    /// Aborts the producer's transaction across the given partitions. Forwards to the concrete
    /// <see cref="TransactionIndex"/>.
    /// </summary>
    public void AbortTransaction(long producerId, IEnumerable<TopicPartition> partitions, long abortOffset)
    {
        var marked = partitions as IReadOnlyCollection<TopicPartition> ?? [.. partitions];
        _transactionIndex.AbortTransaction(producerId, marked, abortOffset);
        CompleteOffsetCommits(producerId, marked, commit: false);
    }

    private void CompleteOffsetCommits(long producerId, IReadOnlyCollection<TopicPartition> partitions, bool commit)
    {
        foreach (var partition in partitions)
        {
            if (string.Equals(partition.Topic, CoordinatorPartitioner.GroupTopic, StringComparison.Ordinal))
                _offsetStore.CompleteTransaction(partition.Partition, producerId, commit);
        }
    }

    // The partition of __consumer_offsets a group's transactional offset commits go into, and its marker.
    private TopicPartition OffsetsPartitionOf(string groupId) =>
        new() { Topic = CoordinatorPartitioner.GroupTopic, Partition = _offsetStore.PartitionFor(groupId) };

    /// <summary>
    /// Records a transactional batch being written. Called from produce path, after
    /// <see cref="VerifyTransactionalBatchAsync"/> has put the partition into its transaction.
    /// </summary>
    public void RecordTransactionalBatch(TopicPartition partition, long producerId, long baseOffset)
        => _transactionIndex.RecordTransactionalBatch(partition, producerId, baseOffset);

    /// <inheritdoc />
    /// <remarks>
    /// The transactional id's coordinator answers. This broker leads the partition, and in a cluster another broker
    /// mostly coordinates the id: then it is asked (#197), as Kafka's leaders send AddPartitionsToTxn v4+.
    /// </remarks>
    public async Task<TxnErrorStatus> VerifyTransactionalBatchAsync(
        string transactionalId, long producerId, short producerEpoch, TopicPartition partition, TransactionVersion version,
        CancellationToken cancellationToken)
    {
        var status = await VerifyHereAsync(transactionalId, producerId, producerEpoch, partition, version, cancellationToken);
        if (status != TxnErrorStatus.NotCoordinator || _remoteVerifier is null)
            return status;
        return await _remoteVerifier.VerifyPartitionAsync(transactionalId, producerId, producerEpoch, partition, version, cancellationToken);
    }

    /// <summary>
    /// The answer of this broker's coordinator alone, for a partition leader that asked it over the inter-broker
    /// channel: it never asks on, so a request between two brokers that each think the other coordinates the id ends.
    /// </summary>
    Task<TxnErrorStatus> ITransactionPartitionVerifier.VerifyPartitionAsync(
        string transactionalId, long producerId, short producerEpoch, TopicPartition partition, TransactionVersion version,
        CancellationToken cancellationToken)
        => VerifyHereAsync(transactionalId, producerId, producerEpoch, partition, version, cancellationToken);

    private Task<TxnErrorStatus> VerifyHereAsync(
        string transactionalId, long producerId, short producerEpoch, TopicPartition partition, TransactionVersion version,
        CancellationToken cancellationToken)
        => WithTransactionAsync(transactionalId, producerId, producerEpoch, txn =>
        {
            if (version >= TransactionVersion.Tv2)
            {
                // V2 adds the partition implicitly with its first batch; the added partition is persisted.
                var changed = txn.ClientTransactionVersion != version;
                txn.ClientTransactionVersion = version;
                var (status, added) = AddToTransaction(txn, partition, groupId: null);
                return (status, changed || added);
            }

            // Kafka's verification (KIP-890 part 1): the partition was added with AddPartitionsToTxn.
            if (txn.State is TransactionState.PrepareCommit or TransactionState.PrepareAbort)
                return (TxnErrorStatus.ConcurrentTransactions, false);
            return (txn.State == TransactionState.Ongoing && txn.Partitions.Contains(partition)
                ? TxnErrorStatus.None
                : TxnErrorStatus.TransactionAbortable, false);
        }, cancellationToken);

    /// <summary>
    /// Validates a produce batch for idempotence (sequence number validation). Produce-hot-path;
    /// returns the neutral <c>ProduceSequenceStatus</c> — the Kafka Produce handler maps it to a
    /// wire <c>ErrorCode</c> at the boundary (b2).
    /// </summary>
    public ProduceSequenceCheck ValidateProduceBatch(
        long producerId, short epoch, int baseSequence, int lastOffsetDelta, TopicPartition topicPartition,
        bool partitionNeverWritten)
    {
        // The log says what this producer wrote to it, also before a restart and through another leader. The coordinator may
        // have given it a newer epoch since.
        var known = _logManager.GetLog(topicPartition)?.Producers?.Check(producerId, epoch, baseSequence, lastOffsetDelta) ?? default;
        if (known.State == ProducerSequenceState.Unknown)
            return _producerStateManager.ValidateSequence(producerId, epoch, baseSequence, lastOffsetDelta, topicPartition, partitionNeverWritten);

        if (known.State == ProducerSequenceState.Fenced || _producerStateManager.IsFenced(producerId, epoch))
            return ProduceSequenceCheck.Failed(ProduceSequenceStatus.InvalidProducerEpoch);

        return known.State switch
        {
            ProducerSequenceState.Next => ProduceSequenceCheck.Ok,
            ProducerSequenceState.Duplicate => ProduceSequenceCheck.Duplicate(known.DuplicateOffset),
            _ => ProduceSequenceCheck.Failed(ProduceSequenceStatus.OutOfOrderSequence),
        };
    }

    /// <inheritdoc/>
    public void CommitProduceBatch(
        long producerId, short epoch, int baseSequence, int lastOffsetDelta,
        TopicPartition topicPartition, long baseOffset)
    {
        _producerStateManager.CommitSequence(
            producerId, epoch, baseSequence, lastOffsetDelta, topicPartition, baseOffset);
    }

    /// <summary>
    /// Handles InitProducerId for transactional producers.
    /// </summary>
    public async Task<InitProducerIdResult> InitProducerIdAsync(InitProducerIdCommand request, CancellationToken cancellationToken)
    {
        // KIP-939 two-phase commit is not offered: answered as Kafka answers it with
        // transaction.two.phase.commit.enable=false. Keeping a prepared transaction is refused as a version this
        // broker does not have; Kafka implements it since November 2026 (KAFKA-15370), which this broker does not
        // follow yet (#319).
        if (request.Enable2Pc)
            return new InitProducerIdResult(TxnErrorStatus.TransactionalIdAuthorizationFailed, -1, -1);
        if (request.KeepPreparedTxn)
            return new InitProducerIdResult(TxnErrorStatus.UnsupportedVersion, -1, -1);

        if (string.IsNullOrEmpty(request.TransactionalId))
        {
            // Non-transactional idempotent producer
            var (producerId, epoch) = _producerStateManager.AllocateProducerId();
            return new InitProducerIdResult(TxnErrorStatus.None, producerId, epoch);
        }

        // Transactional producer: only the leader of the id's partition of __transaction_state answers (KAFKA-21181).
        var here = OwnershipStatus(request.TransactionalId);
        if (here != TxnErrorStatus.None)
            return new InitProducerIdResult(here, -1, -1);

        var txnMetadata = _transactionsByTxnId.GetOrAdd(request.TransactionalId, txnId =>
        {
            var (pid, ep) = _producerStateManager.AllocateProducerId();
            return new TransactionMetadata
            {
                TransactionalId = txnId,
                ProducerId = pid,
                ProducerEpoch = ep,
                State = TransactionState.Empty,
                TransactionTimeoutMs = request.TransactionTimeoutMs
            };
        });

        await txnMetadata.Lock.WaitAsync(cancellationToken);
        try
        {
            // KIP-892 Server-Side Defense: the client never raises the epoch. If the request
            // names a producer-id at all, it must match the current incarnation; an older
            // epoch from the same producer-id means a zombie that recovered after we already
            // fenced it.
            //
            // A request with ProducerId == -1 (no prior identity) is the "fresh init" path;
            // we re-allocate / bump on top of the current state instead of trusting client
            // input. A retry with the exact current (pid, epoch) is idempotent and returns
            // the current values.
            const long NoProducerId = -1;
            const short NoProducerEpoch = -1;
            if (request.ProducerId != NoProducerId)
            {
                if (request.ProducerId != txnMetadata.ProducerId
                    || request.ProducerEpoch < txnMetadata.ProducerEpoch)
                {
                    _logger.LogInformation(
                        "KIP-892 fence: rejecting InitProducerId for {TransactionalId} (zombie pid={ZombiePid}, epoch={ZombieEpoch}; current pid={Pid}, epoch={Epoch})",
                        txnMetadata.TransactionalId,
                        request.ProducerId,
                        request.ProducerEpoch,
                        txnMetadata.ProducerId,
                        txnMetadata.ProducerEpoch);

                    return new InitProducerIdResult(TxnErrorStatus.InvalidProducerEpoch, txnMetadata.ProducerId, txnMetadata.ProducerEpoch);
                }

                if (request.ProducerEpoch == txnMetadata.ProducerEpoch
                    && txnMetadata.State == TransactionState.Empty)
                {
                    // Idempotent retry from the current incarnation, nothing in flight — return as-is.
                    return new InitProducerIdResult(TxnErrorStatus.None, txnMetadata.ProducerId, txnMetadata.ProducerEpoch);
                }
            }

            // Markers of an ending transaction are being written; the client retries once it completed.
            if (txnMetadata.State is TransactionState.PrepareCommit or TransactionState.PrepareAbort)
            {
                return new InitProducerIdResult(TxnErrorStatus.ConcurrentTransactions, NoProducerId, NoProducerEpoch);
            }

            if (txnMetadata.State == TransactionState.Ongoing)
            {
                // Producer crash recovery / fencing: abort the in-flight transaction. The epoch is bumped
                // first, so the abort markers carry the epoch that fences the previous incarnation; a producer
                // id rotation (epoch exhausted) applies only after them, since the markers must name the id
                // the transaction's batches were written with.
                PrepareEpochBump(txnMetadata);

                if (txnMetadata.Partitions.Count > 0)
                {
                    _logger.LogInformation(
                        "Fencing producer {TransactionalId}: aborting in-flight transaction with {PartitionCount} partitions",
                        txnMetadata.TransactionalId,
                        txnMetadata.Partitions.Count);

                    // The abort is durable before any marker is written, so a coordinator that takes over completes it.
                    var prepared = await PrepareAsync(txnMetadata, commit: false, cancellationToken);
                    if (prepared != TxnErrorStatus.None)
                        return new InitProducerIdResult(prepared, NoProducerId, NoProducerEpoch);
                    var written = await WriteMarkersAsync(txnMetadata, commit: false, cancellationToken);
                    txnMetadata.CompletionInProgress = false;
                    if (!written)
                    {
                        // A partition's leader did not take its marker: the expiry pass completes the abort, and the
                        // producer retries meanwhile, as Kafka answers it.
                        return new InitProducerIdResult(TxnErrorStatus.ConcurrentTransactions, NoProducerId, NoProducerEpoch);
                    }
                }

                ClearTransactionContents(txnMetadata);
                ApplyEpochBump(txnMetadata);
            }
            else if (request.ProducerId == NoProducerId && request.ProducerEpoch == NoProducerEpoch)
            {
                // Fresh-init from a brand-new producer over an existing transactional-id
                // with no in-flight txn: bump the epoch so any zombie still using the
                // previous epoch is fenced on its very next request. Server-owned, not
                // client-driven.
                BumpEpoch(txnMetadata);
            }

            txnMetadata.State = TransactionState.Empty;
            txnMetadata.TransactionTimeoutMs = request.TransactionTimeoutMs;
            var persisted = await PersistAsync(txnMetadata, cancellationToken);
            if (persisted != TxnErrorStatus.None)
                return new InitProducerIdResult(persisted, NoProducerId, NoProducerEpoch);

            return new InitProducerIdResult(TxnErrorStatus.None, txnMetadata.ProducerId, txnMetadata.ProducerEpoch);
        }
        finally
        {
            txnMetadata.Lock.Release();
        }
    }

    /// <summary>
    /// Handles AddPartitionsToTxn.
    /// </summary>
    public async Task<AddPartitionsToTxnResult> AddPartitionsToTxnAsync(AddPartitionsToTxnCommand request, CancellationToken cancellationToken)
    {
        (TxnErrorStatus, bool) Add(TransactionMetadata txn)
        {
            var changed = false;
            foreach (var topic in request.Topics)
            {
                foreach (var partition in topic.Partitions)
                {
                    var (status, added) = AddToTransaction(txn, new TopicPartition { Topic = topic.Topic, Partition = partition }, groupId: null);
                    if (status != TxnErrorStatus.None)
                        return (status, changed);
                    changed |= added;
                }
            }
            return (TxnErrorStatus.None, changed);
        }

        var status = await WithTransactionAsync(request.TransactionalId, request.ProducerId, request.ProducerEpoch, Add, cancellationToken);

        var results = new List<AddPartitionsTopicResult>(request.Topics.Count);
        foreach (var topic in request.Topics)
        {
            var partitionResults = new List<TxnPartitionStatus>(topic.Partitions.Count);
            foreach (var partition in topic.Partitions)
            {
                partitionResults.Add(new TxnPartitionStatus(partition, status));
            }
            results.Add(new AddPartitionsTopicResult(topic.Topic, partitionResults));
        }
        return new AddPartitionsToTxnResult(results);
    }

    /// <summary>
    /// Handles AddOffsetsToTxn: the group's partition of <c>__consumer_offsets</c> joins the transaction, as in Kafka,
    /// so its marker completes the offsets the group coordinator stages there (#197).
    /// </summary>
    public async Task<AddOffsetsToTxnResult> AddOffsetsToTxnAsync(AddOffsetsToTxnCommand request, CancellationToken cancellationToken)
    {
        var status = await WithTransactionAsync(request.TransactionalId, request.ProducerId, request.ProducerEpoch,
            txn => AddToTransaction(txn, OffsetsPartitionOf(request.GroupId), request.GroupId), cancellationToken);

        if (status == TxnErrorStatus.None)
        {
            _logger.LogDebug("Added consumer group {GroupId} to transaction {TransactionalId}",
                request.GroupId, request.TransactionalId);
        }
        return new AddOffsetsToTxnResult(status);
    }

    /// <summary>
    /// Handles TxnOffsetCommit - commits consumer offsets as part of a transaction.
    /// </summary>
    public async Task<TxnOffsetCommitResult> TxnOffsetCommitAsync(TxnOffsetCommitCommand request, CancellationToken cancellationToken)
    {
        // Resolve each topic to its (Name, TopicId) pair once so both the
        // pending-offset store (name-keyed) and the v6 response wire (id-keyed)
        // see consistent values. KIP-1319 (v6) sends only TopicId on the wire;
        // pre-v6 sends only Name.
        var resolved = new List<(string? Name, Guid TopicId, TxnErrorStatus ResolveError, IReadOnlyList<TxnOffsetCommitPartition> Partitions)>(request.Topics.Count);
        foreach (var t in request.Topics)
        {
            string? name = t.Name;
            var topicId = t.TopicId;
            var resolveError = TxnErrorStatus.None;
            if (topicId != Guid.Empty && string.IsNullOrEmpty(name))
            {
                // v6 path — resolve TopicId → Name via the log manager.
                var meta = _logManager.GetTopicMetadataById(topicId);
                if (meta is null)
                {
                    resolveError = TxnErrorStatus.UnknownTopicId;
                }
                else
                {
                    name = meta.Name;
                }
            }
            else if (!string.IsNullOrEmpty(name) && topicId == Guid.Empty)
            {
                // Pre-v6 path — fill TopicId from the log manager so the
                // response side can echo it back at v6 if needed.
                topicId = _logManager.GetTopicId(name);
            }
            resolved.Add((name, topicId, resolveError, t.Partitions));
        }

        var partitionStatus = new Dictionary<(int Topic, int Partition), TxnErrorStatus>();
        var status = await StageTransactionalOffsetsAsync(request, resolved, partitionStatus, cancellationToken);

        var topics = new List<TxnOffsetCommitTopicResult>(resolved.Count);
        for (var i = 0; i < resolved.Count; i++)
        {
            var r = resolved[i];
            var partitionResults = new List<TxnOffsetCommitPartitionResult>(r.Partitions.Count);
            foreach (var p in r.Partitions)
            {
                var partitionResult = status != TxnErrorStatus.None
                    ? status
                    : partitionStatus.GetValueOrDefault((i, p.Partition), TxnErrorStatus.None);
                partitionResults.Add(new TxnOffsetCommitPartitionResult(p.Partition, partitionResult));
            }
            topics.Add(new TxnOffsetCommitTopicResult { Name = r.Name, TopicId = r.TopicId, Partitions = partitionResults });
        }

        return new TxnOffsetCommitResult(topics);
    }

    /// <summary>
    /// TxnOffsetCommit reaches the group's coordinator, as in Kafka (#197): the broker that leads the group's partition
    /// of <c>__consumer_offsets</c>. It asks the transactional id's coordinator whether that partition is in the
    /// transaction — under transactions V2 the coordinator adds it — and writes the offsets into the partition as a
    /// batch of the transaction, pending until its marker.
    /// </summary>
    private async Task<TxnErrorStatus> StageTransactionalOffsetsAsync(
        TxnOffsetCommitCommand request,
        List<(string? Name, Guid TopicId, TxnErrorStatus ResolveError, IReadOnlyList<TxnOffsetCommitPartition> Partitions)> resolved,
        Dictionary<(int Topic, int Partition), TxnErrorStatus> partitionStatus,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(request.TransactionalId) || string.IsNullOrEmpty(request.GroupId))
            return TxnErrorStatus.InvalidRequest;
        switch (_offsetStore.OwnershipOf(request.GroupId))
        {
            case CoordinatorOwnership.NotOwned:
                return TxnErrorStatus.NotCoordinator;
            case CoordinatorOwnership.Loading:
                return TxnErrorStatus.CoordinatorLoadInProgress;
        }

        // The transaction's answer, from its coordinator wherever that is. That it could not be asked is no word on
        // the group: the client retries rather than looking for another group coordinator.
        var verified = await VerifyTransactionalBatchAsync(
            request.TransactionalId, request.ProducerId, request.ProducerEpoch, OffsetsPartitionOf(request.GroupId),
            request.TransactionVersion, cancellationToken);
        if (verified is TxnErrorStatus.NotCoordinator or TxnErrorStatus.CoordinatorLoadInProgress)
            return TxnErrorStatus.CoordinatorNotAvailable;
        if (verified != TxnErrorStatus.None)
            return verified;

        var offsets = new List<CommittedOffset>();
        for (var i = 0; i < resolved.Count; i++)
        {
            var r = resolved[i];
            foreach (var partition in r.Partitions)
            {
                if (r.ResolveError != TxnErrorStatus.None)
                    partitionStatus[(i, partition.Partition)] = r.ResolveError;
                else
                    offsets.Add(new CommittedOffset(r.Name ?? string.Empty, partition.Partition, partition.CommittedOffset));
            }
        }

        var written = await _offsetStore.CommitTransactionalOffsetsAsync(
            request.GroupId, request.ProducerId, request.ProducerEpoch, offsets, cancellationToken);
        if (written == StateWriteStatus.Ok)
        {
            _logger.LogDebug("Staged {Count} offsets for transaction {TransactionalId}, group {GroupId}",
                offsets.Count, request.TransactionalId, request.GroupId);
        }
        return written switch
        {
            StateWriteStatus.Ok => TxnErrorStatus.None,
            StateWriteStatus.NotCoordinator => TxnErrorStatus.NotCoordinator,
            StateWriteStatus.LoadInProgress => TxnErrorStatus.CoordinatorLoadInProgress,
            _ => TxnErrorStatus.CoordinatorNotAvailable,
        };
    }

    /// <summary>
    /// Handles EndTxn (commit or abort), with Kafka's answers for transactions V1 and V2
    /// (<see cref="EndTxnTransition"/>). Under V2 the epoch is bumped and returned.
    /// </summary>
    public async Task<EndTxnResult> EndTxnAsync(EndTxnCommand request, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(request.TransactionalId))
            return new EndTxnResult(TxnErrorStatus.InvalidRequest);
        var here = OwnershipStatus(request.TransactionalId);
        if (here != TxnErrorStatus.None)
            return new EndTxnResult(here);
        if (!_transactionsByTxnId.TryGetValue(request.TransactionalId, out var txn))
            return new EndTxnResult(TxnErrorStatus.InvalidProducerIdMapping);

        await txn.Lock.WaitAsync(cancellationToken);
        try
        {
            var decision = EndTxnTransition.Decide(txn, request.ProducerId, request.ProducerEpoch, request.Committed, request.TransactionVersion);
            switch (decision.Outcome)
            {
                case EndTxnOutcome.Refuse:
                    return new EndTxnResult(decision.Error);
                case EndTxnOutcome.AlreadyDone:
                    return new EndTxnResult(TxnErrorStatus.None, txn.ProducerId, txn.ProducerEpoch);
            }

            if (decision.Empty)
            {
                _logger.LogDebug("Ending empty transaction {TransactionalId}", txn.TransactionalId);
                txn.TxnStartTime = DateTimeOffset.UtcNow;
            }

            txn.ClientTransactionVersion = request.TransactionVersion;
            if (request.TransactionVersion >= TransactionVersion.Tv2)
            {
                PrepareEpochBump(txn);
            }
            // The decision is durable before any marker is written: a coordinator that takes over completes it.
            var prepared = await PrepareAsync(txn, request.Committed, cancellationToken);
            if (prepared != TxnErrorStatus.None)
                return new EndTxnResult(prepared);
        }
        finally
        {
            txn.Lock.Release();
        }

        // The outcome is decided and durable: the answer does not wait for a partition leader that cannot take its
        // marker now — the expiry pass completes the transaction, and the producer is answered
        // CONCURRENT_TRANSACTIONS meanwhile.
        var (producerId, producerEpoch) = await WriteMarkersAndCompleteAsync(txn, request.Committed, cancellationToken);
        return new EndTxnResult(TxnErrorStatus.None, producerId, producerEpoch);
    }

    /// <summary>
    /// Aborts the transactions that outlived their timeout and finishes the ones left in PrepareCommit /
    /// PrepareAbort (a restart, or an EndTxn whose marker writing was cancelled). The timeout abort fences
    /// the producer: the epoch is bumped, so its next produce is refused and a commit still in flight is
    /// answered PRODUCER_FENCED.
    /// </summary>
    internal async Task ExpireTransactionsAsync(DateTimeOffset now, CancellationToken cancellationToken)
    {
        foreach (var txn in _transactionsByTxnId.Values)
        {
            bool commit;
            await txn.Lock.WaitAsync(cancellationToken);
            try
            {
                if ((txn.State is TransactionState.PrepareCommit or TransactionState.PrepareAbort) && !txn.CompletionInProgress)
                {
                    commit = txn.State == TransactionState.PrepareCommit;
                    if (txn.OutcomeUnrecorded)
                    {
                        // No marker before the outcome is durable: another coordinator could decide otherwise.
                        var recorded = await RecordOutcomeAsync(txn, cancellationToken);
                        if (recorded != TxnErrorStatus.None)
                        {
                            _logger.LogWarning("The outcome of {TransactionalId}, {State}, is still not recorded: {Status}", txn.TransactionalId, txn.State, recorded);
                            continue;
                        }
                    }
                    txn.CompletionInProgress = true;
                    _logger.LogInformation("Completing transaction {TransactionalId} left in {State}", txn.TransactionalId, txn.State);
                }
                else if (txn.IsTimedOut(now))
                {
                    commit = false;
                    _logger.LogWarning(
                        "Transaction {TransactionalId} timed out after {TimeoutMs}ms, aborting",
                        txn.TransactionalId,
                        txn.TransactionTimeoutMs);
                    PrepareEpochBump(txn);
                    var prepared = await PrepareAsync(txn, commit: false, cancellationToken);
                    if (prepared != TxnErrorStatus.None)
                    {
                        // Not durable, so no marker is written; the next pass tries again.
                        _logger.LogWarning("The timeout abort of {TransactionalId} was not recorded: {Status}", txn.TransactionalId, prepared);
                        continue;
                    }
                }
                else
                {
                    continue;
                }
            }
            finally
            {
                txn.Lock.Release();
            }

            try
            {
                await WriteMarkersAndCompleteAsync(txn, commit, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex, "Failed to complete transaction {TransactionalId}", txn.TransactionalId);
                await txn.Lock.WaitAsync(CancellationToken.None);
                txn.CompletionInProgress = false; // the next pass retries
                txn.Lock.Release();
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="action"/> on the transaction under its lock, after Kafka's checks for a request
    /// from the producer: the transactional id must be known and belong to the producer id, and the epoch must
    /// be the current one.
    /// </summary>
    /// <remarks>
    /// A change the action reports is written to <c>__transaction_state</c> before the answer, still under the lock,
    /// so the record is the state that was decided on (#197).
    /// </remarks>
    private async Task<TxnErrorStatus> WithTransactionAsync(
        string? transactionalId, long producerId, short producerEpoch,
        Func<TransactionMetadata, (TxnErrorStatus Status, bool Changed)> action, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(transactionalId))
            return TxnErrorStatus.InvalidRequest;
        var here = OwnershipStatus(transactionalId);
        if (here != TxnErrorStatus.None)
            return here;
        if (!_transactionsByTxnId.TryGetValue(transactionalId, out var txn))
            return TxnErrorStatus.InvalidProducerIdMapping;

        await txn.Lock.WaitAsync(cancellationToken);
        try
        {
            if (producerId != txn.ProducerId)
                return TxnErrorStatus.InvalidProducerIdMapping;
            if (producerEpoch != txn.ProducerEpoch)
                return TxnErrorStatus.ProducerFenced;
            var (status, changed) = action(txn);
            if (status != TxnErrorStatus.None || !changed)
                return status;
            return await PersistAsync(txn, cancellationToken);
        }
        finally
        {
            txn.Lock.Release();
        }
    }

    // Whether this broker coordinates the transactional id now.
    private TxnErrorStatus OwnershipStatus(string transactionalId) => _stateLog.OwnershipOf(transactionalId) switch
    {
        CoordinatorOwnership.Owned => TxnErrorStatus.None,
        CoordinatorOwnership.Loading => TxnErrorStatus.CoordinatorLoadInProgress,
        _ => TxnErrorStatus.NotCoordinator,
    };

    // Writes the transaction to __transaction_state; called with its lock held.
    private async Task<TxnErrorStatus> PersistAsync(TransactionMetadata txn, CancellationToken cancellationToken)
        => await _stateLog.WriteAsync(txn, cancellationToken) switch
        {
            StateWriteStatus.Ok => TxnErrorStatus.None,
            StateWriteStatus.NotCoordinator => TxnErrorStatus.NotCoordinator,
            StateWriteStatus.LoadInProgress => TxnErrorStatus.CoordinatorLoadInProgress,
            _ => TxnErrorStatus.CoordinatorNotAvailable,
        };

    // Under the state log's lock: a partition of __transaction_state was read, and its transactions are this
    // broker's — as the previous coordinator left them. An ongoing one stays ongoing (the producer may still end it,
    // or its timeout aborts it); a prepared one is completed by the next expiry pass, its outcome decided already.
    private void LoadPartition(int partition, IReadOnlyList<TransactionMetadata> transactions)
    {
        foreach (var txn in transactions)
        {
            _producerStateManager.RegisterProducerId(txn.ProducerId, txn.ProducerEpoch);
            if (txn.NextProducerId != -1)
                _producerStateManager.RegisterProducerId(txn.NextProducerId, 0);
            if (txn.State is TransactionState.Ongoing or TransactionState.PrepareCommit or TransactionState.PrepareAbort)
            {
                _logger.LogInformation(
                    "Took over transaction {TransactionalId} in {State} with {PartitionCount} partition(s)",
                    txn.TransactionalId, txn.State, txn.Partitions.Count);
            }
            _transactionsByTxnId[txn.TransactionalId] = txn;
        }
        _logger.LogInformation("Coordinating {Count} transactional id(s) of __transaction_state-{Partition}", transactions.Count, partition);
    }

    // Under the state log's lock: another broker leads the partition now, or this one reads it afresh.
    private void UnloadPartition(int partition)
    {
        foreach (var transactionalId in _transactionsByTxnId.Keys)
        {
            if (_stateLog.PartitionFor(transactionalId) == partition)
                _transactionsByTxnId.TryRemove(transactionalId, out _);
        }
    }

    /// <summary>
    /// Adds a partition or a consumer group to the transaction, starting it when none is ongoing. Called with the
    /// transaction's lock held.
    /// </summary>
    /// <returns>The outcome, and whether the transaction changed and is to be written.</returns>
    private static (TxnErrorStatus Status, bool Changed) AddToTransaction(TransactionMetadata txn, TopicPartition? partition, string? groupId)
    {
        var changed = false;
        switch (txn.State)
        {
            case TransactionState.PrepareCommit or TransactionState.PrepareAbort:
                return (TxnErrorStatus.ConcurrentTransactions, false);
            case TransactionState.Dead:
                return (TxnErrorStatus.InvalidTxnState, false);
            case TransactionState.Empty or TransactionState.CompleteCommit or TransactionState.CompleteAbort:
                ClearTransactionContents(txn);
                txn.State = TransactionState.Ongoing;
                txn.TxnStartTime = DateTimeOffset.UtcNow;
                changed = true;
                break;
        }

        if (partition is not null)
            changed |= txn.Partitions.Add(partition.Value);
        if (groupId is not null)
            changed |= txn.ConsumerGroups.Add(groupId);

        txn.LastActivityTime = DateTimeOffset.UtcNow;
        return (TxnErrorStatus.None, changed);
    }

    /// <summary>
    /// The epoch bump of an ending transaction under transactions V2 and of a timeout abort. When the epoch is
    /// exhausted, the transaction completes onto a fresh producer id instead (<see cref="TransactionMetadata.NextProducerId"/>).
    /// Called with the lock held.
    /// </summary>
    private void PrepareEpochBump(TransactionMetadata txn)
    {
        txn.LastProducerEpoch = txn.ProducerEpoch;
        if (TransactionMetadata.IsEpochExhausted(txn.ProducerEpoch))
        {
            txn.NextProducerId = _producerStateManager.AllocateProducerId().ProducerId;
        }
        if (txn.ProducerEpoch < short.MaxValue)
        {
            txn.ProducerEpoch++;
        }
    }

    /// <summary>
    /// The epoch bump of InitProducerId: the new incarnation gets the next epoch, or a fresh producer id at epoch 0
    /// when the epoch is exhausted. Called with the lock held.
    /// </summary>
    private void BumpEpoch(TransactionMetadata txn)
    {
        txn.LastProducerEpoch = txn.ProducerEpoch;
        if (TransactionMetadata.IsEpochExhausted(txn.ProducerEpoch))
        {
            txn.PreviousProducerId = txn.ProducerId;
            txn.ProducerId = _producerStateManager.AllocateProducerId().ProducerId;
            txn.ProducerEpoch = 0;
        }
        else
        {
            txn.ProducerEpoch++;
            _producerStateManager.AdvanceEpoch(txn.ProducerId, txn.ProducerEpoch);
        }
    }

    /// <summary>Moves the transaction to PrepareCommit / PrepareAbort and persists it. Called with the lock held.</summary>
    private async Task<TxnErrorStatus> PrepareAsync(TransactionMetadata txn, bool commit, CancellationToken cancellationToken)
    {
        txn.State = commit ? TransactionState.PrepareCommit : TransactionState.PrepareAbort;
        txn.LastActivityTime = DateTimeOffset.UtcNow;
        return await RecordOutcomeAsync(txn, cancellationToken);
    }

    /// <summary>
    /// Persists a prepared transaction, whose outcome is decided. Where it is recorded, the caller completes the
    /// transaction; where it is not, too few replicas in sync for example, the expiry pass records and completes it.
    /// Called with the lock held.
    /// </summary>
    private async Task<TxnErrorStatus> RecordOutcomeAsync(TransactionMetadata txn, CancellationToken cancellationToken)
    {
        txn.CompletionInProgress = true;
        txn.OutcomeUnrecorded = true;
        try
        {
            var recorded = await PersistAsync(txn, cancellationToken);
            txn.OutcomeUnrecorded = recorded != TxnErrorStatus.None;
            return recorded;
        }
        finally
        {
            if (txn.OutcomeUnrecorded)
                txn.CompletionInProgress = false;
        }
    }

    /// <summary>
    /// Writes the markers of a prepared transaction to the partitions that lack one yet, each on its leader. True once
    /// every partition has its marker. Called by the one completing the transaction.
    /// </summary>
    private async Task<bool> WriteMarkersAsync(TransactionMetadata txn, bool commit, CancellationToken cancellationToken)
    {
        var outstanding = txn.Partitions.Where(p => !txn.MarkersWritten.Contains(p)).ToList();
        if (outstanding.Count == 0)
            return true;

        var complete = false;
        try
        {
            var written = await _markers.WriteAsync(txn, outstanding, commit, _coordinatorEpoch, cancellationToken);
            txn.MarkersWritten.UnionWith(written);
            complete = txn.MarkersWritten.Count >= txn.Partitions.Count;
            if (!complete)
            {
                _logger.LogWarning(
                    "Transaction {TransactionalId}: {Count} partition(s) have no {Marker} marker yet; the next pass writes them",
                    txn.TransactionalId, outstanding.Count - written.Count, commit ? "COMMIT" : "ABORT");
            }
            return complete;
        }
        finally
        {
            // Also where the client went away and the writing was cancelled: from here on the expiry pass has it.
            if (!complete)
                txn.CompletionInProgress = false;
        }
    }

    /// <summary>
    /// Writes the markers of a prepared transaction, commits or discards its offsets, and completes it.
    /// Runs without the lock — the transaction is visibly in PrepareCommit / PrepareAbort meanwhile, so a
    /// concurrent request is answered CONCURRENT_TRANSACTIONS — and takes it to complete. Returns the producer
    /// id and epoch the client continues with.
    /// </summary>
    /// <remarks>
    /// A transaction completes once every partition has its marker (#197): one whose leader did not take it stays
    /// prepared, and the expiry pass tries again.
    /// </remarks>
    private async Task<(long ProducerId, short ProducerEpoch)> WriteMarkersAndCompleteAsync(
        TransactionMetadata txn, bool commit, CancellationToken cancellationToken)
    {
        if (!await WriteMarkersAsync(txn, commit, cancellationToken))
        {
            await txn.Lock.WaitAsync(CancellationToken.None);
            try
            {
                return txn.NextProducerId != -1 ? (txn.NextProducerId, (short)0) : (txn.ProducerId, txn.ProducerEpoch);
            }
            finally
            {
                txn.Lock.Release();
            }
        }

        // The markers are written: completing must not be cancelled, or the transaction stays prepared.
        await txn.Lock.WaitAsync(CancellationToken.None);
        try
        {
            txn.State = commit ? TransactionState.CompleteCommit : TransactionState.CompleteAbort;
            ClearTransactionContents(txn);
            txn.CompletionInProgress = false;

            ApplyEpochBump(txn);

            // The markers are out; a completion that does not reach the log leaves the transaction prepared there,
            // and the coordinator that takes it over writes the markers again — harmless, as each names its outcome.
            var completed = await PersistAsync(txn, CancellationToken.None);
            if (completed != TxnErrorStatus.None)
                _logger.LogWarning("The completion of {TransactionalId} was not recorded: {Status}", txn.TransactionalId, completed);
            return (txn.ProducerId, txn.ProducerEpoch);
        }
        finally
        {
            txn.Lock.Release();
        }
    }

    /// <summary>
    /// Makes a prepared epoch bump effective: the producer continues on the fresh producer id at epoch 0 when the
    /// epoch was exhausted, otherwise at the transaction's epoch — with fresh sequences when that epoch is new to
    /// the produce path (transactions V2, a timeout abort). Called with the lock held.
    /// </summary>
    private void ApplyEpochBump(TransactionMetadata txn)
    {
        if (txn.NextProducerId != -1)
        {
            txn.PreviousProducerId = txn.ProducerId;
            txn.ProducerId = txn.NextProducerId;
            txn.ProducerEpoch = 0;
            txn.NextProducerId = -1;
        }
        _producerStateManager.AdvanceEpoch(txn.ProducerId, txn.ProducerEpoch);
    }

    private static void ClearTransactionContents(TransactionMetadata txn)
    {
        txn.Partitions.Clear();
        txn.MarkersWritten.Clear();
        txn.ConsumerGroups.Clear();
    }

    /// <summary>
    /// Lists transactions with optional filters.
    /// </summary>
    /// <param name="statesFilter">Names of <see cref="TransactionState"/> values to match. Empty / null means all states.</param>
    /// <param name="producerIdFilter">Producer ids to match. Empty / null means all producers.</param>
    /// <param name="minDurationMs">KIP-994 (v1+): only return transactions whose last-activity timestamp is older than this many ms. Negative or zero means no duration filter.</param>
    /// <param name="transactionalIdPattern">KIP-1152 (v2+): regular expression that the transactional id must match. Null or empty means no pattern filter. Invalid regex falls through silently — Surgewave prefers a permissive listing over a hard error here, matching librdkafka's behaviour.</param>
    public IReadOnlyList<TransactionListing> ListTransactions(
        IEnumerable<string>? statesFilter = null,
        IEnumerable<long>? producerIdFilter = null,
        long minDurationMs = -1,
        string? transactionalIdPattern = null)
    {
        var stateSet = statesFilter?.Select(s => Enum.TryParse<TransactionState>(s, ignoreCase: true, out var state) ? state : TransactionState.Empty)
            .Where(s => s != TransactionState.Empty)
            .ToHashSet();
        var producerIdSet = producerIdFilter?.ToHashSet();

        var durationCutoff = minDurationMs > 0
            ? (long?)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - minDurationMs
            : null;

        System.Text.RegularExpressions.Regex? regex = null;
        if (!string.IsNullOrEmpty(transactionalIdPattern))
        {
            try
            {
                regex = new System.Text.RegularExpressions.Regex(
                    transactionalIdPattern,
                    System.Text.RegularExpressions.RegexOptions.CultureInvariant,
                    TimeSpan.FromMilliseconds(50));
            }
            catch (ArgumentException)
            {
                // Bad pattern: degrade to no filter rather than dropping all results.
                regex = null;
            }
        }

        return _transactionsByTxnId.Values
            .Where(t => stateSet == null || stateSet.Count == 0 || stateSet.Contains(t.State))
            .Where(t => producerIdSet == null || producerIdSet.Count == 0 || producerIdSet.Contains(t.ProducerId))
            .Where(t => durationCutoff == null || t.LastActivityTime.ToUnixTimeMilliseconds() <= durationCutoff.Value)
            .Where(t => regex == null || RegexMatchSafe(regex, t.TransactionalId))
            .Select(t => new TransactionListing(t.TransactionalId, t.ProducerId, t.State.ToString()))
            .ToList();
    }

    /// <summary>
    /// Apply a regex with the per-pattern <see cref="System.Text.RegularExpressions.RegexMatchTimeoutException"/>
    /// safety net. The Regex constructor sets a 50 ms MatchTimeout to prevent
    /// a malicious or pathological pattern (Cox-style backtracking bait, e.g.
    /// <c>(a+)+$</c> against a long pure-'a' input) from blocking the listing.
    /// When the timeout fires we treat the id as <c>not matched</c> rather
    /// than aborting the entire listing — the same defensive shape as the
    /// invalid-pattern-degrades-to-no-filter case at construction time.
    /// </summary>
    private static bool RegexMatchSafe(System.Text.RegularExpressions.Regex regex, string input)
    {
        try
        {
            return regex.IsMatch(input);
        }
        catch (System.Text.RegularExpressions.RegexMatchTimeoutException)
        {
            return false;
        }
    }

    /// <summary>
    /// KIP-664 <c>DescribeProducers</c>: builds a per-partition producer snapshot by asking the
    /// producer-state manager which producer ids have written to (or hold a transaction on) each
    /// requested partition. Per Kafka the response is per-partition; the neutral status is None
    /// on every row (as before) — unknown-topic rows still surface so admin tools can correlate
    /// request and response indices.
    /// </summary>
    public DescribeProducersResult DescribeProducers(DescribeProducersCommand request)
    {
        var topicResults = new List<DescribeProducersTopicResult>(request.Topics.Count);
        foreach (var topic in request.Topics)
        {
            var partitionResults = new List<DescribeProducersPartitionResult>(topic.PartitionIndexes.Count);
            foreach (var partitionIndex in topic.PartitionIndexes)
            {
                var partition = new TopicPartition { Topic = topic.Name, Partition = partitionIndex };
                var producers = _producerStateManager.GetActiveProducersForPartition(partition);

                var producerStates = new List<TxnProducerState>(producers.Count);
                var written = _logManager.GetLog(partition)?.Producers?.Producers() ?? [];
                foreach (var p in written)
                {
                    producerStates.Add(new TxnProducerState
                    {
                        ProducerId = p.ProducerId,
                        ProducerEpoch = p.Epoch,
                        LastSequence = p.LastSequence,
                        LastTimestamp = p.LastTimestamp,
                        CoordinatorEpoch = -1,
                        CurrentTxnStartOffset = p.TransactionStartOffset,
                    });
                }

                // Those the log does not know: they added the partition to their transaction and wrote nothing yet.
                foreach (var p in producers.Where(p => !written.Any(w => w.ProducerId == p.ProducerId)))
                {
                    producerStates.Add(new TxnProducerState
                    {
                        ProducerId = p.ProducerId,
                        ProducerEpoch = p.Epoch,
                        LastSequence = p.LastSequence,
                        LastTimestamp = -1,
                        CoordinatorEpoch = -1,
                        CurrentTxnStartOffset = p.HasOngoingTransaction ? 0 : -1,
                    });
                }

                partitionResults.Add(new DescribeProducersPartitionResult
                {
                    PartitionIndex = partitionIndex,
                    Status = TxnErrorStatus.None,
                    ErrorMessage = null,
                    ActiveProducers = producerStates,
                });
            }
            topicResults.Add(new DescribeProducersTopicResult(topic.Name, partitionResults));
        }

        return new DescribeProducersResult(topicResults);
    }

    /// <summary>
    /// Describes transactions by transactional IDs.
    /// </summary>
    public IReadOnlyList<TransactionDescription> DescribeTransactions(IEnumerable<string> transactionalIds)
    {
        var result = new List<TransactionDescription>();
        foreach (var txnId in transactionalIds)
        {
            var here = OwnershipStatus(txnId);
            if (here != TxnErrorStatus.None)
            {
                // NOT_COORDINATOR (16), COORDINATOR_LOAD_IN_PROGRESS (14): the client asks the id's coordinator.
                result.Add(new TransactionDescription(txnId, "Unknown", -1, -1, 0, 0, [],
                    here == TxnErrorStatus.CoordinatorLoadInProgress ? 14 : 16));
                continue;
            }
            if (_transactionsByTxnId.TryGetValue(txnId, out var txn))
            {
                result.Add(new TransactionDescription(
                    txn.TransactionalId,
                    txn.State.ToString(),
                    txn.ProducerId,
                    txn.ProducerEpoch,
                    txn.TransactionTimeoutMs,
                    txn.LastActivityTime.ToUnixTimeMilliseconds(),
                    txn.Partitions.Select(p => (p.Topic, p.Partition)).ToList(),
                    0));
            }
            else
            {
                result.Add(new TransactionDescription(
                    txnId,
                    "Unknown",
                    -1,
                    -1,
                    0,
                    0,
                    new List<(string, int)>(),
                    59)); // UNKNOWN_PRODUCER_ID
            }
        }
        return result;
    }
}
