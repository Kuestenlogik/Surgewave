using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    private ReplicationTransitionQueue? _transitions;

    // Completed when this broker has caught up with the metadata log, cancelled when the controller stops first.
    private readonly TaskCompletionSource _metadataCaughtUp = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Sets the queue that carries out what the metadata log implies for this broker's replicas, so that
    /// <see cref="WaitForMetadataCaughtUpAsync"/> also waits for the transitions of the entries applied while
    /// catching up. Absent it, the wait ends when the entries are applied.
    /// </summary>
    public void SetReplicationTransitions(ReplicationTransitionQueue transitions) => _transitions = transitions;

    // The incarnation the broker's lifecycle loop registers with, and this controller registers its own broker with
    // when it takes office; _raftSelfIncarnation stands in where there is no lifecycle loop.
    private Guid _lifecycleIncarnation;

    // Sends the lifecycle loop's next heartbeat now.
    private Action? _heartbeatNow;

    /// <summary>
    /// Sets the incarnation this process registers with when another broker is the controller, so that
    /// <see cref="WaitForMetadataCaughtUpAsync"/> knows that registration as this process's own (#271), and how the
    /// loop that registers is told to send its next heartbeat now.
    /// </summary>
    /// <remarks>
    /// The controller unfences a broker by the heartbeat that says it has applied its own registration (#160). The
    /// loop sent that one an interval after it had registered; it is asked for when the registration is applied
    /// here (#326), because a broker reports itself ready only once it is unfenced.
    /// </remarks>
    public void SetLifecycleIncarnation(Guid incarnationId, Action? heartbeatNow = null)
    {
        _lifecycleIncarnation = incarnationId;
        _heartbeatNow = heartbeatNow;
    }

    // The id of this broker's log directory, which the controller registers itself with as every broker's
    // lifecycle loop does (#347).
    private Guid _localDirectoryId;

    /// <summary>Tells the controller the id of this broker's log directory, before it is started.</summary>
    public void SetLocalDirectoryId(Guid directoryId) => _localDirectoryId = directoryId;

    /// <summary>
    /// Whether this broker has caught up with the metadata log since it started; see
    /// <see cref="WaitForMetadataCaughtUpAsync"/>.
    /// </summary>
    public bool IsMetadataCaughtUp => _metadataCaughtUp.Task.IsCompletedSuccessfully;

    /// <summary>
    /// Where this broker stands with the cluster's metadata now, where <see cref="IsMetadataCaughtUp"/> says once
    /// that it got there after its start (#263).
    /// </summary>
    /// <remarks>
    /// A broker cut off from the leader of the metadata log goes on with what it knew: it answers with leaders and
    /// configs that have changed since. The controller fences it when it has not heard from it for
    /// <see cref="ClusteringConfig.NativeSessionTimeoutMs"/>, which the other brokers learn and this one cannot. So it
    /// draws the same conclusion from its own side after the same time.
    /// </remarks>
    public MetadataStanding MetadataStanding
    {
        get
        {
            if (!IsMetadataCaughtUp)
                return MetadataStanding.CatchingUp;
            if (_raftNode is { } raftNode && raftNode.SinceLeaderContact > TimeSpan.FromMilliseconds(_config.NativeSessionTimeoutMs))
                return MetadataStanding.CutOff;
            return _membership?.IsKnownFenced(_config.BrokerId) == true ? MetadataStanding.Fenced : MetadataStanding.Current;
        }
    }

    /// <summary>
    /// The startup handshake: completes when this broker has caught up with the metadata log, at once if it already
    /// has. Cancelled with <paramref name="ct"/>, and when the controller stops before the broker got there.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A broker that has just started holds its metadata log and has applied none of it: it knows no topic, no
    /// config and no controller until its Raft node leads or follows a leader, and answers a client from that state
    /// if it lets one in. A host therefore waits for this before it accepts clients and before it reports itself
    /// ready — as a Kafka broker in KRaft mode starts processing requests only after it has caught up with the
    /// metadata log.
    /// </para>
    /// <para>
    /// Caught up is what <see cref="Raft.RaftNode.WaitForCaughtUpAsync"/> says — on a broker that is its whole quorum:
    /// elected, and its own log applied; in a cluster: applied what the leader of the current term had committed —
    /// and, with <see cref="SetReplicationTransitions"/>, the replica transitions of those entries carried out, so
    /// the broker also leads and follows the partitions the log gives it.
    /// </para>
    /// <para>
    /// And registered (#271), with <see cref="SetMembership"/>: the registration of this process — the controller's
    /// own when it takes office, any other broker's through its lifecycle loop — is in the metadata log and applied
    /// here. The controller places the replicas of a new topic on the brokers that are registered, so a broker that
    /// took a client's request to create one before it was registered itself was left out of that topic for good.
    /// As a Kafka broker, which starts processing requests only once the controller has registered and unfenced it.
    /// A registration an earlier run of this broker left in the log does not count: it names another incarnation.
    /// </para>
    /// <para>
    /// And unfenced (#326): the controller has heard from this broker that it has applied its registration, and said
    /// so in the log. Until then no replica is placed on this broker, it is elected for nothing, and Metadata does
    /// not name it — a client let in before would be told of a cluster this broker is not part of yet.
    /// </para>
    /// <para>
    /// Not bounded. A broker that cannot reach a quorum has no metadata to answer from and stays not ready for as
    /// long as that lasts; its Raft node logs every election it loses. The same holds for a broker the controller
    /// does not register — one of another cluster, say.
    /// </para>
    /// </remarks>
    public Task WaitForMetadataCaughtUpAsync(CancellationToken ct) => _metadataCaughtUp.Task.WaitAsync(ct);

    // Started with the controller, under its lifetime.
    private async Task CatchUpWithMetadataAsync(Raft.RaftNode raftNode, CancellationToken ct)
    {
        try
        {
            await raftNode.WaitForCaughtUpAsync(ct).ConfigureAwait(false);
            if (_transitions is { } transitions)
                await transitions.WhenCarriedOutAsync(ct).ConfigureAwait(false);
            await WaitForOwnRegistrationAsync(ct).ConfigureAwait(false);
            await WaitForOwnUnfenceAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The controller, the node or the queue stopped first.
            _metadataCaughtUp.TrySetCanceled(CancellationToken.None);
            return;
        }

        // Said before it is signalled, so that it precedes in the log whatever a waiter says next — the host's ready
        // line, for one.
        LogMetadataCaughtUp(_config.BrokerId, raftNode.CommitIndex);
        _metadataCaughtUp.TrySetResult();

        // A voter whose entry of the voter set is not what it runs with tells the leader (#347).
        await KeepOwnVoterEntryAsync(raftNode, ct).ConfigureAwait(false);
    }

    // Completes when the registration of this process is applied to this broker's own cluster state.
    private async Task WaitForOwnRegistrationAsync(CancellationToken ct)
    {
        if (_membership is not { } membership)
            return;

        var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnRegistrationApplied(int brokerId, Guid incarnationId)
        {
            if (brokerId == _config.BrokerId
                && (incarnationId == _raftSelfIncarnation || (_lifecycleIncarnation != Guid.Empty && incarnationId == _lifecycleIncarnation)))
            {
                registered.TrySetResult();
            }
        }

        membership.RegistrationApplied += OnRegistrationApplied;
        try
        {
            // Applied already, while the log was caught up with: the lone broker that took office at once.
            if (membership.TryGetIncarnation(_config.BrokerId, out var incarnation))
                OnRegistrationApplied(_config.BrokerId, incarnation);

            if (!registered.Task.IsCompleted)
                LogWaitingForRegistration(_config.BrokerId);
            await registered.Task.WaitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            membership.RegistrationApplied -= OnRegistrationApplied;
        }
    }

    // Completes when this broker's own state in the membership is unfenced: the controller's decision, applied here.
    private async Task WaitForOwnUnfenceAsync(CancellationToken ct)
    {
        if (_membership is not { } membership)
            return;

        var unfenced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnFenceApplied(int brokerId, bool fenced)
        {
            if (brokerId == _config.BrokerId && !fenced)
                unfenced.TrySetResult();
        }

        // Subscribed before the look, so an unfence applied between the two is not missed.
        membership.FenceApplied += OnFenceApplied;
        try
        {
            if (!membership.IsKnownFenced(_config.BrokerId))
                return;

            LogWaitingForUnfence(_config.BrokerId);
            await unfenced.Task.WaitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            membership.FenceApplied -= OnFenceApplied;
        }
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Broker {BrokerId} is registered and waits for the controller to unfence it")]
    private partial void LogWaitingForUnfence(int brokerId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Broker {BrokerId} has applied the metadata log and waits for its registration with the controller")]
    private partial void LogWaitingForRegistration(int brokerId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Broker {BrokerId} has caught up with the metadata log, is registered and unfenced (commit index {CommitIndex})")]
    private partial void LogMetadataCaughtUp(int brokerId, long commitIndex);
}
