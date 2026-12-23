using System.Threading.Channels;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Carries out the replication transitions a committed metadata entry implies, in log
/// order and off the Raft apply loop (#165).
/// </summary>
/// <remarks>
/// <para>
/// A leadership change has two effects on every broker: knowing who leads the partition,
/// and acting on it — taking over as leader, or starting to fetch from the new one. The
/// controller push does both. The metadata log did only the first: the state machine wrote
/// cluster state and stopped, so the log knew and nobody acted.
/// </para>
/// <para>
/// Off the apply loop because <see cref="Raft.IRaftStateMachine.Apply"/> is synchronous and
/// runs inside it. Awaiting a follower's transition there would block consensus behind an
/// I/O-bound operation — a slow disk on one broker would stall commits for the cluster. The
/// push path runs these on a request thread for the same reason.
/// </para>
/// <para>
/// One consumer, so transitions happen in the order the log committed them. Two workers
/// could apply epoch 7 after epoch 8 and leave a partition following a leader that has
/// already been replaced; the per-transition epoch check makes that recoverable rather than
/// permanent, but ordering keeps it from arising.
/// </para>
/// <para>
/// Unbounded on purpose. A bounded channel would have to either block the apply loop — the
/// thing this exists to avoid — or drop transitions, and a dropped one is a partition that
/// silently never starts replicating. Metadata changes are rare relative to data, and a
/// backlog here means the broker is already failing to keep up in a way that dropping would
/// hide rather than fix.
/// </para>
/// </remarks>
public sealed class ReplicationTransitionQueue : IAsyncDisposable
{
    private readonly ReplicaManager _replicaManager;
    private readonly int _localBrokerId;
    private readonly ILogger<ReplicationTransitionQueue> _logger;
    private readonly Channel<PendingTransition> _channel =
        Channel.CreateUnbounded<PendingTransition>(new UnboundedChannelOptions { SingleReader = true });
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _worker;

    /// <summary>Creates the queue that carries out leader and follower changes one after the other.</summary>
    public ReplicationTransitionQueue(
        ReplicaManager replicaManager,
        int localBrokerId,
        ILogger<ReplicationTransitionQueue> logger)
    {
        _replicaManager = replicaManager;
        _localBrokerId = localBrokerId;
        _logger = logger;
        _worker = Task.Run(() => RunAsync(_cts.Token));
    }

    /// <summary>
    /// Queues the transition a committed leadership change implies for this broker, if any.
    /// </summary>
    /// <remarks>
    /// Returns without queueing when this broker is neither the new leader nor a replica —
    /// the partition is simply none of its business, which is the common case in a cluster
    /// of any size and must not cost a queue entry per broker per change.
    /// </remarks>
    /// <param name="partition">The partition.</param>
    /// <param name="leaderBrokerId">The broker that leads the partition.</param>
    /// <param name="leaderEpoch">The epoch of the leader.</param>
    /// <param name="replicas">The brokers that hold a replica, the preferred leader first.</param>
    /// <param name="topicId">
    /// The topic's id: a transition of a topic that is deleted by the time its turn comes is not carried out.
    /// </param>
    public void EnqueueLeadershipChange(
        TopicPartition partition, int leaderBrokerId, int leaderEpoch, IReadOnlyList<int> replicas, Guid topicId = default)
    {
        if (Route(partition, leaderBrokerId, leaderEpoch, replicas, _localBrokerId) is { } transition)
            _channel.Writer.TryWrite(transition with { TopicId = topicId });
    }

    /// <summary>
    /// Queues letting go of a deleted topic: its replicas here are stopped and their logs deleted. On every broker,
    /// also one that is no replica now — it may have been one, and hold data that is to be deleted later.
    /// </summary>
    public void EnqueueTopicDeletion(string topic, Guid topicId) =>
        _channel.Writer.TryWrite(
            new PendingTransition(new TopicPartition { Topic = topic, Partition = -1 }, -1, 0, TopicId: topicId, TopicDeleted: true));

    /// <summary>
    /// Queues what a change of a partition's replicas means for this broker (#249): it starts to follow the leader where
    /// it comes in, and lets the partition go where it is taken out. A broker that is a replica before and after has
    /// nothing to do — the leader and its epoch are the same.
    /// </summary>
    public void EnqueueReplicaChange(
        TopicPartition partition, int leaderBrokerId, int leaderEpoch, IReadOnlyList<int> before, IReadOnlyList<int> after)
    {
        var was = before.Contains(_localBrokerId);
        var isNow = after.Contains(_localBrokerId);
        if (isNow && !was)
            EnqueueLeadershipChange(partition, leaderBrokerId, leaderEpoch, after);
        else if (was && !isNow)
            _channel.Writer.TryWrite(new PendingTransition(partition, -1, leaderEpoch, TakenOut: true));
    }

    /// <summary>
    /// Queues giving this broker's log manager the topic's config from the metadata log (#119), in log order with the
    /// leadership changes, so a partition this broker takes over later runs with it.
    /// </summary>
    public void EnqueueTopicConfigChange(string topic) =>
        _channel.Writer.TryWrite(new PendingTransition(new TopicPartition { Topic = topic, Partition = -1 }, -1, 0, ConfigOnly: true));

    /// <summary>
    /// Queues letting go of what this broker holds of topics that were deleted by entries of the metadata log it was given
    /// a snapshot in the place of (#354).
    /// </summary>
    internal void EnqueueDeletedTopics(IReadOnlyList<DeletedTopicImage> deleted) =>
        _channel.Writer.TryWrite(new PendingTransition(new TopicPartition { Topic = string.Empty, Partition = -1 }, -1, 0, Deleted: deleted));

    /// <summary>
    /// Queues letting go of the partitions this broker has a log of and is no replica of: entries it was given a snapshot
    /// in the place of have taken it out of them (#354).
    /// </summary>
    internal void EnqueueForeignReplicas() =>
        _channel.Writer.TryWrite(new PendingTransition(new TopicPartition { Topic = string.Empty, Partition = -1 }, -1, 0, Foreign: true));

    /// <summary>
    /// Completes when every transition queued before this call has been carried out: the broker then acts as the
    /// metadata applied so far says — it leads and follows the partitions it should, with their topics' configs.
    /// Cancelled with <paramref name="ct"/>, and when the queue is disposed first.
    /// </summary>
    /// <remarks>
    /// A marker that travels through the queue behind them, so the wait ends on the worker reaching it and not on a
    /// look at the queue's length, which says nothing about the transition under way.
    /// </remarks>
    public Task WhenCarriedOutAsync(CancellationToken ct)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var marker = new PendingTransition(new TopicPartition { Topic = string.Empty, Partition = -1 }, -1, 0, Reached: reached);
        if (!_channel.Writer.TryWrite(marker))
            reached.TrySetCanceled();
        return reached.Task.WaitAsync(ct);
    }

    /// <summary>
    /// Decides which transition a leadership change implies for a given broker, or none.
    /// </summary>
    /// <remarks>
    /// Separated from the queueing so the rule can be asserted directly. Testing it through
    /// the queue would mean either running a replica manager against real storage, or a
    /// stand-in that restates the rule — and a test that restates the rule tests itself.
    /// </remarks>
    internal static PendingTransition? Route(
        TopicPartition partition, int leaderBrokerId, int leaderEpoch, IReadOnlyList<int> replicas, int localBrokerId)
    {
        if (leaderBrokerId == localBrokerId)
            return new PendingTransition(partition, LeaderBrokerId: -1, leaderEpoch);

        // No leader (#253): a replica stops following the one it had. Not to be mistaken for the -1 above.
        if (leaderBrokerId < 0)
        {
            return replicas.Contains(localBrokerId)
                ? new PendingTransition(partition, LeaderBrokerId: -1, leaderEpoch, NoLeader: true)
                : null;
        }

        // Not the leader and not a replica: the partition is none of this broker's business,
        // which is most of them in a cluster of any size.
        return replicas.Contains(localBrokerId)
            ? new PendingTransition(partition, leaderBrokerId, leaderEpoch)
            : null;
    }

    private async Task RunAsync(CancellationToken ct)
    {
        try
        {
            await foreach (var pending in _channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    if (pending.Reached is { } reached)
                    {
                        reached.TrySetResult();
                    }
                    else if (pending.Deleted is { } deleted)
                    {
                        foreach (var topic in deleted.Where(t => _replicaManager.HoldsDataOf(t.Name, t.TopicId)))
                            await _replicaManager.LetTopicGoAsync(topic.Name, topic.TopicId, ct).ConfigureAwait(false);
                    }
                    else if (pending.Foreign)
                    {
                        _replicaManager.RetireForeignReplicas();
                    }
                    else if (pending.TopicDeleted)
                    {
                        await _replicaManager.LetTopicGoAsync(pending.Partition.Topic, pending.TopicId, ct).ConfigureAwait(false);
                    }
                    else if (_replicaManager.IsGone(pending.Partition.Topic, pending.TopicId))
                    {
                        // Its deletion is behind it in the queue.
                    }
                    else if (pending.ConfigOnly)
                    {
                        _replicaManager.ApplyTopicConfig(pending.Partition.Topic);
                    }
                    else if (pending.TakenOut)
                    {
                        _replicaManager.RetireReplica(pending.Partition);
                    }
                    else if (pending.NoLeader)
                    {
                        _replicaManager.HaveNoLeader(pending.Partition, pending.LeaderEpoch);
                    }
                    else if (pending.LeaderBrokerId < 0)
                    {
                        await _replicaManager.BecomeLeaderAsync(pending.Partition, pending.LeaderEpoch, ct, pending.TopicId)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await _replicaManager.BecomeFollowerAsync(
                            pending.Partition, pending.LeaderBrokerId, pending.LeaderEpoch, ct, pending.TopicId).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    // Per transition, as the push path is per partition: one partition that
                    // cannot transition must not stop the rest. The controller re-sends the
                    // state on the next change, and the broker's own fetch loop retries.
                    _logger.LogError(ex,
                        "Replication transition failed for {Topic}-{Partition} (leader {Leader}, epoch {Epoch})",
                        pending.Partition.Topic, pending.Partition.Partition, pending.LeaderBrokerId, pending.LeaderEpoch);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutdown.
        }
    }

    private int _disposed;

    /// <summary>Stops the worker. Once: a second call finds nothing to stop — it used to throw (#266).</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _channel.Writer.TryComplete();
        await _cts.CancelAsync().ConfigureAwait(false);

        try { await _worker.ConfigureAwait(false); }
        catch (OperationCanceledException) { /* expected */ }

        // Whoever waits for a marker the worker never reached is told so.
        while (_channel.Reader.TryRead(out var left))
            left.Reached?.TrySetCanceled();

        _cts.Dispose();
    }

    /// <param name="Partition">The partition.</param>
    /// <param name="LeaderBrokerId">-1 means "we are the leader"; otherwise the leader to follow.</param>
    /// <param name="LeaderEpoch">The epoch of the leader.</param>
    /// <param name="ConfigOnly">Whether only the configuration of the topic has changed.</param>
    /// <param name="Reached">Set on a marker, which is no transition: completed when the worker gets to it.</param>
    /// <param name="NoLeader">The partition has no leader: this broker, a replica, follows nobody.</param>
    /// <param name="TakenOut">This broker is no replica of the partition any more.</param>
    /// <param name="TopicId">The id of the partition's topic, empty where it is not known.</param>
    /// <param name="Deleted">Topics that are deleted, of a snapshot; the partition says nothing.</param>
    /// <param name="Foreign">The partitions this broker holds and is no replica of; the partition says nothing.</param>
    /// <param name="TopicDeleted">The whole topic is deleted; the partition says only its name.</param>
    internal readonly record struct PendingTransition(
        TopicPartition Partition, int LeaderBrokerId, int LeaderEpoch, bool ConfigOnly = false, TaskCompletionSource? Reached = null,
        bool NoLeader = false, bool TakenOut = false, Guid TopicId = default, bool TopicDeleted = false,
        IReadOnlyList<DeletedTopicImage>? Deleted = null, bool Foreign = false);
}
