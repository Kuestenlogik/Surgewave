using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// #60 Inc4/Inc5 — the neutral, in-Clustering implementation of <see cref="INativeInterBrokerService"/>.
/// Applies decoded native inter-broker requests to local broker/cluster state, matching the semantics
/// of the Kafka-wire <c>InterBrokerApiHandler</c> — without any Protocol.Kafka dependency.
/// </summary>
public sealed partial class ClusterStateInterBrokerService : INativeInterBrokerService
{
    private readonly ILogger<ClusterStateInterBrokerService> _logger;
    private readonly ClusterState _clusterState;
    private readonly ReplicaManager _replicaManager;
    private readonly LogManager _logManager;
    private readonly int _localBrokerId;
    private readonly IIsrUpdateApplier? _isrUpdateApplier;
    private readonly ClusterMembershipService? _membership;
    private readonly ITransactionMarkerSink? _markerSink;
    private readonly BrokerRegistrationCoordinator? _registrationCoordinator;
    private readonly IControlledShutdownCoordinator? _shutdownCoordinator;
    private readonly IClusterTopicCreator? _topicCreator;
    private readonly ITransactionPartitionVerifier? _transactionVerifier;
    private readonly Kuestenlogik.Surgewave.Coordination.ShareGroups.IShareStatePersister? _shareState;
    private readonly IClusterTopicConfigWriter? _topicConfigs;
    private readonly IClusterLeaderElector? _leaderElector;
    private readonly IClusterGroupConfigWriter? _groupConfigs;
    private readonly IQuorumDescriber? _quorum;
    private readonly Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate? _commitGate;
    private readonly IDeadLetterAppender? _deadLetters;

    /// <summary>Creates the service that carries out what other brokers ask of this one.</summary>
    public ClusterStateInterBrokerService(
        ILogger<ClusterStateInterBrokerService> logger,
        ClusterState clusterState,
        ReplicaManager replicaManager,
        LogManager logManager,
        int localBrokerId,
        IIsrUpdateApplier? isrUpdateApplier = null,
        ClusterMembershipService? membership = null,
        ITransactionMarkerSink? markerSink = null,
        BrokerRegistrationCoordinator? registrationCoordinator = null,
        IControlledShutdownCoordinator? shutdownCoordinator = null,
        IClusterTopicCreator? topicCreator = null,
        ITransactionPartitionVerifier? transactionVerifier = null,
        Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate? commitGate = null,
        Kuestenlogik.Surgewave.Coordination.ShareGroups.IShareStatePersister? shareState = null,
        IClusterGroupConfigWriter? groupConfigs = null,
        IClusterTopicConfigWriter? topicConfigs = null,
        IQuorumDescriber? quorum = null,
        IClusterLeaderElector? leaderElector = null,
        IDeadLetterAppender? deadLetters = null)
    {
        _deadLetters = deadLetters;
        _logger = logger;
        _quorum = quorum;
        _clusterState = clusterState;
        _replicaManager = replicaManager;
        _logManager = logManager;
        _localBrokerId = localBrokerId;
        _isrUpdateApplier = isrUpdateApplier;
        _membership = membership;
        _markerSink = markerSink;
        _registrationCoordinator = registrationCoordinator;
        _shutdownCoordinator = shutdownCoordinator;
        _topicCreator = topicCreator;
        _transactionVerifier = transactionVerifier;
        _commitGate = commitGate;
        _shareState = shareState;
        _groupConfigs = groupConfigs;
        _topicConfigs = topicConfigs;
        _leaderElector = leaderElector;
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyTopicConfigAsync(TopicConfigChangePayload payload, CancellationToken ct = default)
    {
        // Only the controller writes to the metadata log; one that lost the role since the caller looked says so.
        if (_topicConfigs is null || !_topicConfigs.IsController)
            return ClusterRpcStatus.NotController;
        return await _topicConfigs.ChangeTopicConfigAsync(payload.Topic, payload.Set, payload.Removed, ct).ConfigureAwait(false)
            ? ClusterRpcStatus.None
            : ClusterRpcStatus.Unknown;
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> AppendDeadLettersAsync(DeadLettersPayload payload, CancellationToken ct = default)
    {
        // The appender here writes to this broker's own log and never asks on.
        if (_deadLetters is null)
            return ClusterRpcStatus.NotLeaderForPartition;
        return await _deadLetters.AppendAsync(
            new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = payload.Topic, Partition = payload.Partition }, payload.RecordBatch, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<VoterChangeResponsePayload> ChangeVoterAsync(VoterChangePayload payload, CancellationToken ct = default)
        => new(_quorum is null
            ? new Raft.VoterChangeResult(Raft.VoterChangeOutcome.NotLeader, "This broker has no metadata log.", -1, -1)
            : await _quorum.ChangeVoterAsLeaderAsync(payload.Change, ct).ConfigureAwait(false));

    /// <inheritdoc/>
    public ValueTask<DescribeQuorumResponsePayload> DescribeQuorumAsync(CancellationToken ct = default)
        => ValueTask.FromResult(_quorum?.DescribeQuorumAsLeader() is { } quorum
            ? new DescribeQuorumResponsePayload(ClusterRpcStatus.None, quorum)
            : new DescribeQuorumResponsePayload(ClusterRpcStatus.NotController, null));

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyGroupConfigAsync(GroupConfigPayload payload, CancellationToken ct = default)
    {
        // Only the controller writes to the metadata log; one that lost the role since the caller looked says so.
        if (_groupConfigs is null || !_groupConfigs.IsController)
            return ClusterRpcStatus.NotController;
        return await _groupConfigs.SetGroupConfigAsync(payload.GroupId, payload.Name, payload.Value, ct).ConfigureAwait(false)
            ? ClusterRpcStatus.None
            : ClusterRpcStatus.Unknown;
    }

    /// <inheritdoc/>
    public async ValueTask<ShareStateResponsePayload> ShareStateAsync(ShareStatePayload payload, CancellationToken ct = default)
    {
        // The persister here is this broker's share coordinator, which answers for the keys it coordinates only.
        if (_shareState is null)
            return new ShareStateResponsePayload(Kuestenlogik.Surgewave.Coordination.ShareGroups.ShareStateStatus.NotCoordinator, -1, null);
        switch (payload.Operation)
        {
            case ShareStateOperation.Read:
            {
                var (status, state) = await _shareState.ReadAsync(payload.Key, ct).ConfigureAwait(false);
                return new ShareStateResponsePayload(status, state?.StateEpoch ?? -1, state);
            }
            case ShareStateOperation.Write when payload.State is not null:
                return new ShareStateResponsePayload(await _shareState.WriteAsync(payload.Key, payload.State, ct).ConfigureAwait(false), payload.State.StateEpoch, null);
            case ShareStateOperation.Initialize:
            {
                var (status, stateEpoch) = await _shareState.InitializeAsync(payload.Key, payload.StartOffset, ct).ConfigureAwait(false);
                return new ShareStateResponsePayload(status, stateEpoch, null);
            }
            case ShareStateOperation.Delete:
                return new ShareStateResponsePayload(await _shareState.DeleteAsync(payload.Key, ct).ConfigureAwait(false), -1, null);
            default:
                return new ShareStateResponsePayload(Kuestenlogik.Surgewave.Coordination.ShareGroups.ShareStateStatus.CoordinatorNotAvailable, -1, null);
        }
    }

    /// <inheritdoc/>
    public IReadOnlyList<KeyValuePair<TopicPartition, PartitionOffsets>> LeaderOffsets(LeaderOffsetsPayload payload)
    {
        var offsets = new List<KeyValuePair<TopicPartition, PartitionOffsets>>();
        foreach (var partition in payload.Partitions)
        {
            if (_clusterState.GetPartitionState(partition)?.LeaderBrokerId == _localBrokerId && _logManager.GetLog(partition) is { } log)
                offsets.Add(new(partition, new PartitionOffsets(log.LogStartOffset, log.HighWatermark)));
        }
        return offsets;
    }

    /// <inheritdoc/>
    public async ValueTask<ForwardRecordsResponsePayload> AppendForwardedAsync(ForwardRecordsPayload payload, CancellationToken ct = default)
    {
        var partition = new TopicPartition { Topic = payload.Topic, Partition = payload.Partition };
        if (_clusterState.GetPartitionState(partition)?.LeaderBrokerId != _localBrokerId
            || _logManager.GetLog(partition) is null
            || _logManager.IsLogDirOffline(partition))
            return new ForwardRecordsResponsePayload(ClusterRpcStatus.NotLeaderForPartition, -1);
        return new ForwardRecordsResponsePayload(
            ClusterRpcStatus.None, await _logManager.AppendBatchAsync(partition, payload.RecordBatch, ct).ConfigureAwait(false));
    }

    /// <inheritdoc/>
    public async ValueTask<TxnErrorStatus> VerifyTxnPartitionAsync(VerifyTxnPartitionPayload payload, CancellationToken ct = default)
    {
        // The verifier here is this broker's own coordinator, which answers for the ids it coordinates and never
        // asks on — a coordinator that lost the id since the leader looked says NotCoordinator, and the leader retries.
        if (_transactionVerifier is null)
            return TxnErrorStatus.NotCoordinator;
        return await _transactionVerifier.VerifyPartitionAsync(
            payload.TransactionalId, payload.ProducerId, payload.ProducerEpoch, payload.Partition, payload.Version, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyCreateTopicAsync(CreateTopicPayload payload, CancellationToken ct = default)
    {
        // Only the controller writes topics to the metadata log; a controller that lost the role since the caller
        // looked says so, and the caller tries again.
        if (_topicCreator is null || !_topicCreator.IsController)
            return ClusterRpcStatus.NotController;

        var created = await _topicCreator.CreateTopicAsync(
            payload.Topic, payload.Partitions, payload.ReplicationFactor,
            payload.Config.Count > 0 ? new Dictionary<string, string>(payload.Config) : null,
            payload.ReplicaAssignment.Count > 0 ? payload.ReplicaAssignment : null, ct).ConfigureAwait(false);
        return created ? ClusterRpcStatus.None : ClusterRpcStatus.Unknown;
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyCreatePartitionsAsync(CreatePartitionsPayload payload, CancellationToken ct = default)
    {
        // As ApplyCreateTopicAsync: only the controller writes to the metadata log.
        if (_topicCreator is null || !_topicCreator.IsController)
            return ClusterRpcStatus.NotController;

        var added = await _topicCreator.AddPartitionsAsync(
            payload.Topic, payload.TotalPartitions,
            payload.ReplicaAssignment.Count > 0 ? payload.ReplicaAssignment : null, ct).ConfigureAwait(false);
        return added ? ClusterRpcStatus.None : ClusterRpcStatus.Unknown;
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyDeleteTopicAsync(DeleteTopicPayload payload, CancellationToken ct = default)
    {
        // As ApplyCreateTopicAsync: only the controller writes to the metadata log.
        if (_topicCreator is null || !_topicCreator.IsController)
            return ClusterRpcStatus.NotController;

        return await _topicCreator.DeleteTopicAsync(payload.Topic, payload.TopicId, ct).ConfigureAwait(false)
            ? ClusterRpcStatus.None
            : ClusterRpcStatus.Unknown;
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyElectLeaderAsync(ElectLeaderPayload payload, CancellationToken ct = default)
    {
        // Asked only as the controller: a broker that is not it would hand the request on, back to the one that asked.
        if (_leaderElector is null || !_leaderElector.IsController)
            return ClusterRpcStatus.NotController;

        return await _leaderElector.ElectLeaderOnRequestAsync(
            new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = payload.Topic, Partition = payload.Partition }, payload.Unclean, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<ControlledShutdownResponsePayload> ApplyControlledShutdownAsync(
        ControlledShutdownPayload payload, CancellationToken ct = default)
    {
        // Only the controller may elect, so only the controller can answer this. A broker that is
        // not it says so and the caller finds the real one — the same shape as every other
        // controller-only op here (#180).
        if (_shutdownCoordinator is null || !_shutdownCoordinator.IsController)
        {
            return new ControlledShutdownResponsePayload(ClusterRpcStatus.NotController, []);
        }

        var stillLed = await _shutdownCoordinator
            .MoveLeadershipAwayAsync(payload.BrokerId, ct)
            .ConfigureAwait(false);

        LogControlledShutdownServed(payload.BrokerId, stillLed.Count);
        return new ControlledShutdownResponsePayload(ClusterRpcStatus.None, stillLed);
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyIsrChangeAsync(AlterPartitionPayload payload, CancellationToken ct = default)
    {
        // Only the controller may apply ISR updates (mirrors the Kafka-wire AlterPartition handler).
        if (_isrUpdateApplier is null || !_isrUpdateApplier.IsController)
            return ClusterRpcStatus.NotController;

        var updated = await _isrUpdateApplier
            .ApplyIsrUpdateAsync(payload.Tp, payload.LeaderId, payload.LeaderEpoch, payload.NewIsr, ct)
            .ConfigureAwait(false);

        if (updated is null)
            return ClusterRpcStatus.UnknownTopicOrPartition;

        LogIsrChangeApplied(payload.Tp.Topic, payload.Tp.Partition, payload.LeaderId, payload.LeaderEpoch);
        return ClusterRpcStatus.None;
    }

    /// <summary>
    /// Commits a joining broker's registration to the metadata log (#171).
    /// </summary>
    /// <remarks>
    /// Delegated so this wire and the Kafka wire cannot drift: both used to write the membership
    /// store directly, which minted an epoch on whichever broker answered and never reached the log.
    /// </remarks>
    public async ValueTask<BrokerRegistrationOutcome> RegisterBrokerAsync(BrokerRegistrationInput input, CancellationToken ct = default)
    {
        if (_registrationCoordinator is null)
            return new BrokerRegistrationOutcome(ClusterRpcStatus.NotController, -1);

        return await _registrationCoordinator.RegisterAsync(input, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public ValueTask<BrokerHeartbeatOutcome> HeartbeatAsync(BrokerHeartbeatInput input, CancellationToken ct = default)
    {
        if (_membership is null || !IsController)
            return ValueTask.FromResult(new BrokerHeartbeatOutcome(ClusterRpcStatus.NotController, IsFenced: true, IsCaughtUp: false, ShouldShutDown: false));

        return ValueTask.FromResult(_membership.Heartbeat(input));
    }

    /// <inheritdoc/>
    public async ValueTask<ClusterRpcStatus> ApplyWriteTxnMarkersAsync(WriteTxnMarkersRequestPayload payload, CancellationToken ct = default)
    {
        // The sender groups by leader, so every partition here should be led by this broker. Verify
        // leadership for ALL of them BEFORE writing any, so a stale-routed frame (topology moved
        // between grouping and apply) is rejected atomically — no partition gets a marker while
        // another is rejected, which would leave a partial write the sender might re-send.
        foreach (var tp in payload.Partitions)
        {
            var state = _clusterState.GetPartitionState(tp);
            if (state is null || state.LeaderBrokerId != _localBrokerId)
            {
                LogTxnMarkerNotLeader(tp.Topic, tp.Partition);
                return ClusterRpcStatus.NotLeaderForPartition;
            }
        }

        var controlType = payload.Commit
            ? KafkaConstants.ControlRecordType.Commit
            : KafkaConstants.ControlRecordType.Abort;

        // Best-effort per-partition write: an I/O error on partition k leaves 0..k-1 applied and
        // returns Unknown (multi-log append can't be made atomic). The native replicator is
        // single-shot (no retry), so a partial apply is never re-sent and no marker is double-written;
        // the marker sink's LSO recalculation is idempotent per producer/partition.
        foreach (var tp in payload.Partitions)
        {
            // No records of the transaction are in a mirror topic, and the marker would take an offset of its own (#7).
            if (_logManager.KnownTopic(tp.Topic) is { IsReadOnly: true })
                continue;

            try
            {
                var markerBatch = ControlBatchBuilder.BuildTransactionMarker(payload.ProducerId, payload.ProducerEpoch, controlType, coordinatorEpoch: payload.CoordinatorEpoch);
                var offset = await _logManager.AppendBatchAsync(tp, markerBatch, ct).ConfigureAwait(false);

                // The coordinator completes the transaction once every marker is written, so a marker counts once
                // the in-sync replicas have it — a leader lost right after the append would otherwise take it along.
                if (_commitGate is not null
                    && !await _commitGate.WaitForDurableCommitAsync(tp, offset + 1, MarkerCommitTimeout, ct).ConfigureAwait(false))
                {
                    LogTxnMarkerNotDurable(tp.Topic, tp.Partition);
                    return ClusterRpcStatus.NotEnoughReplicas;
                }

                if (payload.Commit)
                    _markerSink?.CommitTransaction(payload.ProducerId, [tp], offset);
                else
                    _markerSink?.AbortTransaction(payload.ProducerId, [tp], offset);

                LogTxnMarkerWritten(tp.Topic, tp.Partition, payload.ProducerId, payload.Commit ? "COMMIT" : "ABORT", offset);
            }
            catch (Exception ex)
            {
                LogTxnMarkerError(tp.Topic, tp.Partition, ex);
                return ClusterRpcStatus.Unknown;
            }
        }

        return ClusterRpcStatus.None;
    }

    private static readonly TimeSpan MarkerCommitTimeout = TimeSpan.FromSeconds(5);

    private bool IsController => _isrUpdateApplier?.IsController ?? (_clusterState.ControllerId == _localBrokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Served controlled shutdown for broker {BrokerId}: {StillLed} partition(s) still with it")]
    private partial void LogControlledShutdownServed(int brokerId, int stillLed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Applied native ISR change for {Topic}-{Partition} from leader {LeaderId} epoch {LeaderEpoch}")]
    private partial void LogIsrChangeApplied(string topic, int partition, int leaderId, int leaderEpoch);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Not leader for {Topic}-{Partition}, refusing native WriteTxnMarkers")]
    private partial void LogTxnMarkerNotLeader(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Wrote native {MarkerType} marker for {Topic}-{Partition}, ProducerId={ProducerId}, Offset={Offset}")]
    private partial void LogTxnMarkerWritten(string topic, int partition, long producerId, string markerType, long offset);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction marker for {Topic}-{Partition} was not replicated in time")]
    private partial void LogTxnMarkerNotDurable(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error writing native transaction marker for {Topic}-{Partition}")]
    private partial void LogTxnMarkerError(string topic, int partition, Exception ex);
}
