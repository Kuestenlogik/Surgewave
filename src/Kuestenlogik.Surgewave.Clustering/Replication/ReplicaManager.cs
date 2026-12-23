using System.Collections.Concurrent;
using System.Runtime.InteropServices;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Exceptions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Manages replicas for this broker, coordinating leader/follower state transitions.
/// </summary>
public sealed partial class ReplicaManager : IAsyncDisposable
{
    private readonly ILogger<ReplicaManager> _logger;
    private readonly ClusterState _clusterState;
    private readonly LogManager _logManager;
    private readonly ClusteringConfig _config;
    private readonly IClusteringMetrics? _metrics;

    private readonly ConcurrentDictionary<TopicPartition, PartitionReplica> _localReplicas = new();
    private readonly ConcurrentDictionary<TopicPartition, PendingProduceAcks> _pendingAcks = new();

    // Track remote replica LEOs for high watermark calculation
    // Key: TopicPartition, Value: Dictionary of BrokerId -> (LEO, LastUpdateTime)
    private readonly ConcurrentDictionary<TopicPartition, ConcurrentDictionary<int, FollowerPosition>> _followerLeos = new();

    /// <param name="Leo">The end of the follower's log.</param>
    /// <param name="LastUpdate">When it was last level with this broker.</param>
    /// <param name="IsJoining">Whether it is not in sync yet, and close enough to be soon.</param>
    private readonly record struct FollowerPosition(long Leo, DateTimeOffset LastUpdate, bool IsJoining);


    private ReplicaFetcher? _replicaFetcher;
    private CancellationTokenSource? _cts;
    private Task? _isrCheckTask;

    /// <summary>
    /// Time after which a lagging replica is removed from ISR.
    /// </summary>
    public Func<TimeSpan> ReplicaLagTimeMax { get; set; } = static () => TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum offset lag before removing from ISR.
    /// </summary>
    public Func<long> ReplicaLagMaxMessages { get; set; } = static () => 10_000;

    /// <summary>
    /// Grace period before removing a lagging replica from ISR.
    /// Prevents thrashing on temporary network issues.
    /// </summary>
    public TimeSpan IsrShrinkGracePeriod { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Creates the manager of the replicas this broker holds.</summary>
    public ReplicaManager(
        ILogger<ReplicaManager> logger,
        ClusterState clusterState,
        LogManager logManager,
        ClusteringConfig config,
        Kuestenlogik.Surgewave.Transport.IPeerTransport peerTransport,
        IClusteringMetrics? metrics = null,
        IIsrChangeNotifier? isrChangeNotifier = null)
    {
        _logger = logger;
        _clusterState = clusterState;
        _logManager = logManager;
        _config = config;
        _peerTransport = peerTransport;
        _metrics = metrics;
        _isrChangeNotifier = isrChangeNotifier;

        // Create the fetcher eagerly (its loop only starts in StartAsync). The
        // cluster components start on a background task, but the controller can
        // push LeaderAndIsr -> BecomeFollowerAsync before ReplicaManager.StartAsync
        // has run; if the fetcher were still null then, StartFetching would be
        // silently dropped (via `?.`) and that follower would never fetch — the
        // race that made ISR formation flaky (#69).
        _replicaFetcher = new ReplicaFetcher(
            _logger,
            _clusterState,
            _logManager,
            this,
            _config,
            _peerTransport,
            _metrics);

        _logManager.LogDirectory.WentOffline += OnLogDirectoryOffline;
    }

    /// <summary>
    /// This broker's log directory has failed (#162): stop replicating into it. Kafka's broker does the same with the
    /// partitions of an offline directory — it stops their fetchers and serves them no more; the controller learns of
    /// the directory from the heartbeat and moves their leaderships to in-sync replicas elsewhere.
    /// </summary>
    private void OnLogDirectoryOffline(LogDirectory directory)
    {
        foreach (var tp in _localReplicas.Keys)
        {
            if (!_logManager.IsLogDirOffline(tp))
                continue;

            _replicaFetcher?.StopFetching(tp);
            _followerLeos.TryRemove(tp, out _);
        }

        LogStoppedReplicatingOfflineDirectory(directory.Path, directory.Id);
    }

    // A transition for a partition in an offline log directory is not carried out: the replica can neither lead nor
    // follow without its log, and taking the leadership in cluster state would advertise a leader that serves nothing.
    private bool RefuseTransitionForOfflineLog(TopicPartition tp)
    {
        if (!_logManager.IsLogDirOffline(tp))
            return false;

        _replicaFetcher?.StopFetching(tp);
        LogTransitionIgnoredOffline(tp.Topic, tp.Partition);
        return true;
    }

    private readonly Kuestenlogik.Surgewave.Transport.IPeerTransport _peerTransport;
    // Optional leader-side hook: fired when THIS broker (as partition leader)
    // actually changes a partition's ISR, so the change can be propagated back
    // to the controller (reverse ISR propagation, #69). Null in single-broker
    // setups and in tests that don't exercise clustering.
    private readonly IIsrChangeNotifier? _isrChangeNotifier;

    // Partitions whose last ISR change the controller has not taken yet, and those with a report on its way (#230):
    // the leader's own view already has the change, so only these keep it reporting until the controller has it.
    private readonly ConcurrentDictionary<TopicPartition, byte> _isrUnreported = new();
    private readonly ConcurrentDictionary<TopicPartition, Task> _isrReporting = new();

    /// <summary>The partition's ISR report on its way, done once it is answered; a completed task when none is.</summary>
    internal Task IsrReportOf(TopicPartition tp) => _isrReporting.TryGetValue(tp, out var report) ? report : Task.CompletedTask;

    /// <summary>Starts the replica fetcher and the checks of the in-sync replicas.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        // Start the replica fetcher loop (the fetcher itself was created in the
        // constructor so BecomeFollowerAsync can register partitions even before
        // StartAsync runs; the loop picks up whatever is already registered).
        await _replicaFetcher!.StartAsync(_cts.Token);

        // Start ISR check background task
        _isrCheckTask = Task.Run(() => IsrCheckLoopAsync(_cts.Token), _cts.Token);

        LogReplicaManagerStarted(_config.BrokerId);
    }

    // Set by the first DisposeAsync. The shipped host stops this in its own order and its service provider
    // disposes it again; the second call cancelled a token source the first had disposed, and that
    // ObjectDisposedException ended the broker process with an unhandled exception instead of 0 (#304).
    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        _logManager.LogDirectory.WentOffline -= OnLogDirectoryOffline;
        _cts?.Cancel();

        if (_replicaFetcher != null)
        {
            await _replicaFetcher.DisposeAsync();
        }

        if (_isrCheckTask != null)
        {
            try { await _isrCheckTask; } catch (OperationCanceledException) { }
        }

        _cts?.Dispose();
    }

    /// <summary>
    /// Raised when this broker starts leading a partition (true) or stops (false): becoming its follower, or no
    /// longer a replica of it. A coordinator that keeps its state in a partition loads it or lets it go here (#205).
    /// </summary>
    public event Action<TopicPartition, bool>? LeadershipChanged;

    private void RaiseLeadershipChanged(TopicPartition tp, bool isLeader)
    {
        try
        {
            LeadershipChanged?.Invoke(tp, isLeader);
        }
        catch (Exception ex)
        {
            LogLeadershipHandlerFailed(tp.Topic, tp.Partition, ex);
        }
    }

    /// <summary>
    /// Called when this broker becomes leader for a partition.
    /// </summary>
    /// <param name="tp">The partition.</param>
    /// <param name="leaderEpoch">The epoch of the leader.</param>
    /// <param name="ct">Cancels the operation.</param>
    /// <param name="topicId">
    /// The cluster-wide topic id when the caller knows it. Optional because not every inter-broker
    /// path carries it: an older controller on the Kafka wire sends no id at all, and a caller that
    /// passes <see cref="Guid.Empty"/> falls back to whatever the cluster state already knows.
    /// </param>
    public async Task BecomeLeaderAsync(TopicPartition tp, int leaderEpoch, CancellationToken ct, Guid topicId = default)
    {
        if (RefuseTransitionForOfflineLog(tp) || RefuseTransitionForAnotherTopicsData(tp, topicId))
            return;

        var replica = GetOrCreateLocalReplica(tp);

        lock (replica)
        {
            replica.State = ReplicaState.Leader;
            replica.LeaderEpoch = leaderEpoch;
            replica.IsInSync = true;
        }

        // Update cluster state
        _clusterState.UpdatePartitionState(tp, state =>
        {
            state.LeaderBrokerId = _config.BrokerId;
            state.LeaderEpoch = leaderEpoch;
            if (!state.Isr.Contains(_config.BrokerId))
            {
                state.Isr.Add(_config.BrokerId);
            }
        });

        // Stop fetching for this partition
        _replicaFetcher?.StopFetching(tp);

        // Clear stale follower LEO tracking from previous leadership
        _followerLeos.TryRemove(tp, out _);

        RegisterAssignedTopic(tp, topicId);

        // What this broker has and the others may not is read once they have told that they do.
        var log = _logManager.GetOrCreateLog(tp);
        log.Lead(leaderEpoch);
        replica.LogEndOffset = log.NextOffset;
        UpdateHighWatermark(tp);

        LogBecameLeader(tp.Topic, tp.Partition, leaderEpoch);
        RaiseLeadershipChanged(tp, isLeader: true);
    }

    /// <summary>
    /// Called when a partition this broker replicates is left without a leader (#253): the last in-sync replica
    /// failed, and this one is not in sync. It stops fetching from the leader it had and leads nothing.
    /// </summary>
    public void HaveNoLeader(TopicPartition tp, int leaderEpoch)
    {
        if (RefuseTransitionForOfflineLog(tp))
            return;

        var replica = GetOrCreateLocalReplica(tp);

        lock (replica)
        {
            replica.State = ReplicaState.Follower;
            replica.LeaderEpoch = leaderEpoch;
            replica.IsInSync = false;
        }

        _clusterState.UpdatePartitionState(tp, state =>
        {
            state.LeaderBrokerId = -1;
            state.LeaderEpoch = leaderEpoch;
        });

        _replicaFetcher?.StopFetching(tp);

        LogHasNoLeader(tp.Topic, tp.Partition, leaderEpoch);
        RaiseLeadershipChanged(tp, isLeader: false);
    }

    /// <summary>
    /// Called when this broker becomes follower for a partition.
    /// </summary>
    /// <inheritdoc cref="BecomeLeaderAsync" path="/param[@name='topicId']"/>
    public async Task BecomeFollowerAsync(TopicPartition tp, int leaderId, int leaderEpoch, CancellationToken ct, Guid topicId = default)
    {
        if (RefuseTransitionForOfflineLog(tp) || RefuseTransitionForAnotherTopicsData(tp, topicId))
            return;

        var replica = GetOrCreateLocalReplica(tp);

        lock (replica)
        {
            replica.State = ReplicaState.Follower;
            replica.LeaderEpoch = leaderEpoch;
            replica.IsInSync = false; // Will become in-sync after catching up
        }

        // Update cluster state
        _clusterState.UpdatePartitionState(tp, state =>
        {
            state.LeaderBrokerId = leaderId;
            state.LeaderEpoch = leaderEpoch;
        });

        // The topic first, so its log is opened with the topic's configuration (#214).
        RegisterAssignedTopic(tp, topicId);

        // Get current log end offset
        var log = _logManager.GetOrCreateLog(tp);
        log.Follow();
        log.HoldHighWatermark();
        replica.LogEndOffset = log.NextOffset;

        // Start fetching from leader
        _replicaFetcher?.StartFetching(tp, leaderId);

        LogBecameFollower(tp.Topic, tp.Partition, leaderId, leaderEpoch);
        RaiseLeadershipChanged(tp, isLeader: false);
    }

    /// <summary>
    /// Tells the local <see cref="LogManager"/> that this topic exists, using what the controller's
    /// assignment proves about it (#118).
    ///
    /// <para>Without this a broker hosts a replica while its own metadata says the topic is unknown,
    /// because replication creates the partition log directly and registers nothing. That only stays
    /// invisible until the broker is promoted: the next client metadata request auto-creates the
    /// topic from broker defaults, and the partition count it advertises disagrees with the rest of
    /// the cluster.</para>
    ///
    /// <para>Called from both transitions on purpose — the Kafka wire and the native inter-broker
    /// service both arrive here, so neither needs to know about topic metadata.</para>
    /// </summary>
    private void RegisterAssignedTopic(TopicPartition tp, Guid topicId)
    {
        // A controller that does not send the id leaves it empty; the cluster state may still know
        // it from an earlier metadata push. Never mint one here — an id this broker invented would
        // answer id lookups with something no other broker recognises under that id.
        if (topicId == Guid.Empty)
        {
            topicId = _clusterState.GetTopic(tp.Topic)?.TopicId ?? Guid.Empty;
        }

        // The controller's view of the topic, which is the best this broker has: every partition of
        // it that has been pushed so far. A partition index is 0-based, so the highest one seen
        // bounds the count from below — and EnsureTopicMetadata only ever raises it.
        var highestPartition = -1;
        var replicaCount = 0;

        foreach (var (knownPartition, state) in _clusterState.PartitionStates)
        {
            if (!string.Equals(knownPartition.Topic, tp.Topic, StringComparison.Ordinal))
                continue;

            if (knownPartition.Partition > highestPartition)
                highestPartition = knownPartition.Partition;

            if (state.Replicas.Count > replicaCount)
                replicaCount = state.Replicas.Count;
        }

        if (highestPartition < tp.Partition)
            highestPartition = tp.Partition;

        // With the topic's configuration from the metadata log (#214): a topic created through the controller has it
        // there only, and its replicas would otherwise run with the broker's defaults — retention, cleanup policy.
        var config = _clusterState.GetTopic(tp.Topic)?.Config;
        _logManager.EnsureTopicMetadata(
            tp.Topic,
            topicId,
            highestPartition + 1,
            (short)Math.Max(replicaCount, 1),
            config);
        // A topic this broker knew before is given the metadata log's config too (#119): it is the topic's, and a
        // broker that took no part in a change has missed it.
        if (config is not null)
            _logManager.ApplyTopicConfig(tp.Topic, config);

        // Seed the cluster state too, so this broker can still name the topic's id after it becomes
        // controller itself: the id it sends out on LeaderAndIsr is sourced from there, and a broker
        // that only ever hosted replicas has never been told to add the topic.
        if (topicId != Guid.Empty && _clusterState.GetTopic(tp.Topic) is null)
        {
            _clusterState.AddTopic(new Kuestenlogik.Surgewave.Core.Models.TopicMetadata
            {
                Name = tp.Topic,
                TopicId = topicId,
                PartitionCount = highestPartition + 1,
                ReplicationFactor = (short)Math.Max(replicaCount, 1),
                Config = [],
                CreatedAt = DateTime.UtcNow
            });
        }
    }

    /// <summary>
    /// Gives this broker's log manager the topic's config as the metadata log has it (#119); a topic this broker hosts
    /// no replica of is none of its business.
    /// </summary>
    public void ApplyTopicConfig(string topic)
    {
        if (_clusterState.GetTopic(topic)?.Config is { } config)
            _logManager.ApplyTopicConfig(topic, config);
    }

    /// <summary>
    /// Check if this broker is the leader for the partition.
    /// </summary>
    public bool IsLeader(TopicPartition tp)
    {
        return _localReplicas.TryGetValue(tp, out var replica) && replica.IsLeader;
    }

    /// <summary>
    /// Get the local replica for a partition.
    /// </summary>
    public PartitionReplica? GetReplica(TopicPartition tp)
    {
        return _localReplicas.TryGetValue(tp, out var replica) ? replica : null;
    }

    /// <summary>
    /// Stop replication for a partition. Called when the broker is being removed as a replica.
    /// </summary>
    public void StopReplica(TopicPartition tp)
    {
        // Stop fetching if we were a follower
        _replicaFetcher?.StopFetching(tp);

        // Remove from local replicas
        _localReplicas.TryRemove(tp, out _);

        // Clear follower LEO tracking if we were leader
        _followerLeos.TryRemove(tp, out _);

        RaiseLeadershipChanged(tp, isLeader: false);
    }

    /// <summary>Whether the topic with this id is no more: deleted, or deleted and created again under another one.</summary>
    internal bool IsGone(string topic, Guid topicId)
        => topicId != Guid.Empty && _clusterState.GetTopic(topic)?.TopicId != topicId;

    /// <summary>
    /// Called when a topic was deleted: this broker stops leading and following its partitions, and deletes what it
    /// holds of them.
    /// </summary>
    /// <remarks>
    /// At once, unlike the log of a partition this broker was taken out of (<see cref="RetireReplica"/>): the topic's
    /// id tells the data of the deleted topic from that of one created since under the same name.
    /// </remarks>
    public async Task LetTopicGoAsync(string topic, Guid topicId, CancellationToken ct)
    {
        foreach (var tp in _localReplicas.Keys.Where(tp => tp.Topic == topic).ToList())
            StopReplica(tp);

        if (await _logManager.DeleteLocalTopicAsync(topic, topicId, ct).ConfigureAwait(false))
        {
            foreach (var tp in _retired.Keys.Where(tp => tp.Topic == topic).ToList())
                _retired.TryRemove(tp, out _);
        }

        // A transition that was under way when the deletion was applied has written the partition's state again.
        if (_clusterState.GetTopic(topic) is not { } known || known.TopicId == topicId)
            _clusterState.RemoveTopic(topic);
        LogTopicLetGo(topic, topicId);
    }

    // What is on this broker's disk under the topic's name is another topic's. While the metadata log is read from the
    // front that is an older topic of the name, whose deletion follows. Kafka refuses the partition as well.
    private bool RefuseTransitionForAnotherTopicsData(TopicPartition tp, Guid topicId)
    {
        if (topicId == Guid.Empty)
            topicId = _clusterState.GetTopic(tp.Topic)?.TopicId ?? Guid.Empty;
        if (!_logManager.HoldsAnotherTopic(tp.Topic, topicId))
            return false;

        LogDataOfAnotherTopic(tp.Topic, tp.Partition, topicId);
        return true;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Topic} ({TopicId}) was deleted; this broker holds nothing of it any more")]
    private partial void LogTopicLetGo(string topic, Guid topicId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Takes no part in {Topic}-{Partition} of the topic {TopicId}: the data here belongs to another topic of that name")]
    private partial void LogDataOfAnotherTopic(string topic, int partition, Guid topicId);

    /// <summary>
    /// How long the log of a partition this broker is no longer a replica of stays on its disk: Kafka's default
    /// <c>file.delete.delay.ms</c>.
    /// </summary>
    internal TimeSpan RetiredLogDelay { get; set; } = TimeSpan.FromMinutes(1);

    // The partitions this broker was taken out of, and since when (#249).
    private readonly ConcurrentDictionary<TopicPartition, DateTimeOffset> _retired = new();

    /// <summary>
    /// Called when this broker is no replica of the partition any more (#249): it stops replicating it at once, and
    /// its log is deleted after <see cref="RetiredLogDelay"/>.
    /// </summary>
    /// <remarks>
    /// Not at once, because a broker that starts reads its metadata log from the front: a partition taken out and
    /// brought back later is taken out again on the way, and its log is one the cluster counts on. By the time the
    /// delay is over the broker knows how that ended.
    /// </remarks>
    public void RetireReplica(TopicPartition tp)
    {
        StopReplica(tp);
        _retired[tp] = DateTimeOffset.UtcNow;
        LogReplicaRetired(tp.Topic, tp.Partition);
    }

    /// <summary>Whether this broker holds data of the topic with this id.</summary>
    internal bool HoldsDataOf(string topic, Guid topicId) => _logManager.HoldsTopic(topic, topicId);

    /// <summary>
    /// Retires every partition this broker has a log of and is no replica of (#354): it was taken out of them by entries
    /// of the metadata log it never saw, because a snapshot had taken their place.
    /// </summary>
    internal void RetireForeignReplicas()
    {
        foreach (var topic in _clusterState.Topics.Values)
        {
            // Data in shared storage is no replica's.
            if (topic.IsDisaggregated)
                continue;

            for (var partition = 0; partition < topic.PartitionCount; partition++)
            {
                var tp = new TopicPartition { Topic = topic.Name, Partition = partition };
                var replicas = _clusterState.ReplicasOf(tp);
                if (replicas.Count > 0 && !replicas.Contains(_config.BrokerId) && !_retired.ContainsKey(tp)
                    && _logManager.HoldsLogOf(tp))
                {
                    RetireReplica(tp);
                }
            }
        }
    }

    /// <summary>Deletes the logs of the partitions this broker was taken out of long enough ago and is no replica of.</summary>
    internal async Task DeleteRetiredLogsAsync(CancellationToken ct)
    {
        foreach (var (tp, since) in _retired)
        {
            if (DateTimeOffset.UtcNow - since < RetiredLogDelay || !_retired.TryRemove(tp, out _))
                continue;
            if (_localReplicas.ContainsKey(tp) || _clusterState.ReplicasOf(tp).Contains(_config.BrokerId))
                continue;

            await _logManager.DeleteLogAsync(tp, ct).ConfigureAwait(false);
            LogRetiredLogDeleted(tp.Topic, tp.Partition);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "No longer a replica of {Topic}-{Partition}; its log is deleted later")]
    private partial void LogReplicaRetired(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "Deleted the log of {Topic}-{Partition}, which this broker is no replica of any more")]
    private partial void LogRetiredLogDeleted(string topic, int partition);

    /// <summary>
    /// Append fetched data to the local follower log. Returns the log-end offset after the append
    /// (the next offset to fetch).
    /// </summary>
    /// <remarks>
    /// The leader packs N complete record batches behind ONE records-length prefix
    /// (ReplicationServer), so this splits the section and appends EACH batch offset-preserving at
    /// its own header base offset. That keeps the log's single-batch contract, so each batch keeps
    /// its own producer CRC (#92), NextOffset advances past EVERY batch rather than only the first
    /// (#93, and the multi-record-batch LEO the #69 fix needs), and per-batch Validate rejects a
    /// genuinely corrupt remote batch instead of silently healing it.
    /// </remarks>
    public Task<long> AppendAsync(TopicPartition tp, byte[] recordBatch, CancellationToken ct)
        => AppendAsync(tp, recordBatch.AsMemory(), ct);

    /// <summary>
    /// <see cref="AppendAsync(TopicPartition, byte[], CancellationToken)"/> over a memory slice: the
    /// follower ingest passes a slice INTO its pooled fetch-response body (#82 S4), so there is no
    /// per-partition copy of the records.
    /// </summary>
    /// <remarks>
    /// The slice's backing array and absolute offset are recovered via <see cref="MemoryMarshal"/> and
    /// fed to the offset-preserving append exactly as a standalone batch <c>byte[]</c> would be — so
    /// per-batch Validate CRC (over <c>buffer[offset..offset+length]</c>), NextOffset advancing past
    /// EVERY batch, and the idempotent <c>baseOffset &gt;= NextOffset</c> skip are byte-for-byte identical
    /// to the array overload. The pooled body is single-owner for this fetch, and the in-place
    /// <c>WriteOffsetAndCrc</c> writes back the same base offset it read from the header, so mutating the
    /// pooled buffer in place is safe and observably a no-op.
    /// </remarks>
    public async Task<long> AppendAsync(TopicPartition tp, ReadOnlyMemory<byte> recordBatch, CancellationToken ct)
    {
        if (!MemoryMarshal.TryGetArray(recordBatch, out var segment) || segment.Array is null)
            throw new InvalidOperationException("Follower record batch must be backed by an array.");
        var buffer = segment.Array;
        var baseArrayOffset = segment.Offset;

        var log = _logManager.GetOrCreateLog(tp);

        var cursor = 0;
        // recordBatch.Span is re-derived each iteration on purpose: a ReadOnlySpan local cannot live
        // across the await below, and Span is a cheap wrapper over the same backing array.
        while (RecordBatchValidator.TryReadBatchBoundary(recordBatch.Span, cursor, out var total, out var baseOffset, out _))
        {
            // Idempotent: skip any batch the log already has. The leader re-sends from an older
            // offset after a connection drop or a partial-commit IO fault; skipping avoids
            // duplicates without relying on the offset-preserving guard throwing.
            if (baseOffset >= log.NextOffset)
            {
                try
                {
                    await log.AppendBatchAtOffsetAsync(buffer, baseArrayOffset + cursor, total, baseOffset, BatchCrcMode.Validate, ct);
                }
                catch (DataCorruptionException ex)
                {
                    // Refuse this batch and everything after it; keep the good prefix. NextOffset
                    // still points at this batch, so the next fetch re-requests it — transient
                    // corruption heals, persistent corruption stalls this follower under-replicated.
                    LogCorruptFollowerBatch(tp.Topic, tp.Partition, ex);
                    break;
                }
            }

            cursor += total;
        }

        // The log's NextOffset is the true LEO after every committed batch.
        var nextOffset = log.NextOffset;

        if (_localReplicas.TryGetValue(tp, out var replica))
        {
            replica.LogEndOffset = nextOffset; // LEO is next offset to write
        }

        return nextOffset;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejected corrupt follower batch for {Topic}-{Partition}; kept the good prefix, will re-fetch")]
    private partial void LogCorruptFollowerBatch(string topic, int partition, Exception ex);

    /// <summary>
    /// Called when a follower reports its fetch position.
    /// Updates ISR and potentially advances the high watermark.
    /// </summary>
    public void UpdateFollowerFetchPosition(TopicPartition tp, int followerId, long fetchOffset)
    {
        if (!IsLeader(tp))
            return;

        var partitionState = _clusterState.GetPartitionState(tp);
        if (partitionState == null)
            return;

        var replica = GetReplica(tp);
        if (replica == null)
            return;

        // Track follower LEO for high watermark calculation. Read the PRIOR
        // entry before overwriting it: the "last time this follower was caught
        // up" timestamp must survive successive lagging reports, otherwise the
        // grace-period check below always measures ~0 elapsed and the ISR shrink
        // never fires (#69).
        var followerLeos = _followerLeos.GetOrAdd(tp, _ => new ConcurrentDictionary<int, FollowerPosition>());
        var now = DateTimeOffset.UtcNow;
        var hadPrev = followerLeos.TryGetValue(followerId, out var prev);

        // Check if follower is caught up
        var leaderLeo = LeaderLogEndOffset(tp, replica);
        var lag = leaderLeo - fetchOffset;

        bool isrChanged = false;

        // Update ISR based on lag with grace period
        if (lag <= ReplicaLagMaxMessages())
        {
            // Follower is caught up — reset its caught-up clock and add to ISR, once it has all that consumers may have
            // read: a member of the ISR can become the leader, and what it lacks would be gone. The high watermark
            // stays where it is until then, so a follower catches up with it under load as well.
            var isMember = _clusterState.GetIsrSnapshot(tp).Contains(followerId);
            followerLeos[followerId] = new(fetchOffset, now, IsJoining: !isMember);
            if (!isMember)
                UpdateHighWatermark(tp);
            if (!isMember && fetchOffset >= GetHighWatermark(tp) && _clusterState.AddToIsr(tp, followerId))
            {
                _metrics?.RecordReplicaJoinedIsr(tp.Topic, tp.Partition);
                isrChanged = true;
            }
        }
        else
        {
            // Lagging — advance the LEO but PRESERVE the last-caught-up time so
            // lag accumulates across reports; only then is the grace period a
            // real elapsed measurement.
            var lastCaughtUp = hadPrev ? prev.LastUpdate : now;
            followerLeos[followerId] = new(fetchOffset, lastCaughtUp, IsJoining: false);

            var timeSinceLastCaughtUp = now - lastCaughtUp;
            if (timeSinceLastCaughtUp > IsrShrinkGracePeriod && partitionState.Isr.Contains(followerId))
            {
                if (_clusterState.RemoveFromIsr(tp, followerId))
                {
                    _metrics?.RecordReplicaLeftIsr(tp.Topic, tp.Partition);
                    isrChanged = true;
                }
                LogFollowerRemovedFromIsr(tp.Topic, tp.Partition, followerId, lag);
            }
        }

        // Reverse ISR propagation: if the ISR actually changed, report the new
        // set to the controller (fire-and-forget so the fetch hot path never
        // blocks on a network round-trip).
        if (isrChanged)
        {
            NotifyIsrChanged(tp, partitionState.LeaderEpoch);
        }
        else if (_isrUnreported.ContainsKey(tp))
        {
            // A change the controller did not take — none was known, or it was unreachable: report it again.
            ReportIsr(tp, partitionState.LeaderEpoch);
        }

        // Update high watermark using ISR minimum LEO
        UpdateHighWatermark(tp);
    }

    /// <summary>
    /// Fire the optional leader-side ISR-change notifier without blocking the
    /// caller. A slow or unreachable controller must never stall the fetch hot
    /// path, so the send runs on a background task and swallows+logs failures;
    /// the ISR reconciles on the next fetch report anyway.
    /// </summary>
    private void NotifyIsrChanged(TopicPartition tp, int leaderEpoch)
    {
        if (_isrChangeNotifier is null)
            return;
        _isrUnreported[tp] = 0;
        ReportIsr(tp, leaderEpoch);
    }

    // Reports the partition's ISR as it is now, one report at a time; one the controller does not take leaves the
    // partition unreported, and the next fetch report or ISR check sends it again (#230). The leader's view had the
    // change before the report, so without this a lost report left the controller's ISR behind for good — and a
    // controlled shutdown found no in-sync successor and elected uncleanly.
    private void ReportIsr(TopicPartition tp, int leaderEpoch)
    {
        var notifier = _isrChangeNotifier;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (notifier is null || !_isrReporting.TryAdd(tp, done.Task))
            return;
        _isrUnreported.TryRemove(tp, out _);

        var isrSnapshot = _clusterState.GetIsrSnapshot(tp);
        _ = Task.Run(async () =>
        {
            try
            {
                if (!await notifier.NotifyIsrChangedAsync(tp, _config.BrokerId, leaderEpoch, isrSnapshot).ConfigureAwait(false))
                    _isrUnreported.TryAdd(tp, 0);
            }
            catch (Exception ex)
            {
                _isrUnreported.TryAdd(tp, 0);
                LogIsrNotifyFailed(tp.Topic, tp.Partition, ex);
            }
            finally
            {
                _isrReporting.TryRemove(tp, out _);
                done.SetResult();
            }
        });
    }

    /// <summary>
    /// This leader's real log end offset.
    /// </summary>
    /// <remarks>
    /// <see cref="PartitionReplica.LogEndOffset"/> is only written when this broker becomes leader
    /// or follower, and — on a leader — never again: producer appends go straight to the log and
    /// the field stays at the promotion offset. Reading it as "the leader's LEO" made the follower
    /// lag come out as zero or negative forever, so no follower could ever be found lagging, and it
    /// pinned the high watermark to the offset the partition had when leadership was won. The log
    /// itself is the only thing that knows. <c>GetLog</c>, not <c>GetOrCreateLog</c>: this runs
    /// concurrently with StopReplica, and materialising a log for a partition this broker no longer
    /// hosts would resurrect it.
    /// </remarks>
    private long LeaderLogEndOffset(TopicPartition tp, PartitionReplica replica)
        => _logManager.GetLog(tp)?.NextOffset ?? replica.LogEndOffset;

    /// <summary>
    /// How far a follower's log and this leader's reach, for the progress of a replica that is brought in (#249); null
    /// where this broker does not lead the partition, or has not heard of the follower since it does.
    /// </summary>
    public (long Follower, long Leader)? LogEndOffsets(TopicPartition tp, int followerId)
        => IsLeader(tp) && GetReplica(tp) is { } replica
           && _followerLeos.TryGetValue(tp, out var followers) && followers.TryGetValue(followerId, out var follower)
            ? (follower.Leo, LeaderLogEndOffset(tp, replica))
            : null;

    /// <summary>
    /// Moves the high watermark to where all replicas are that count: those in sync, and those about to be. Without
    /// any but this broker it is the end of the log.
    /// </summary>
    private void UpdateHighWatermark(TopicPartition tp)
    {
        if (_clusterState.GetPartitionState(tp) is not { } partitionState
            || GetReplica(tp) is not { IsLeader: true } replica
            || _logManager.GetLog(tp) is not { } log)
        {
            return;
        }

        // One at a time: of two followers that report at once, one may leave the ISR and the other join it.
        lock (replica.HighWatermarkGate)
        {
            var positions = _followerLeos.GetValueOrDefault(tp);
            var end = log.NextOffset;
            var isAlone = true;
            foreach (var member in _clusterState.GetIsrSnapshot(tp))
            {
                if (member == _config.BrokerId)
                    continue;

                // One that has not reported yet may have nothing.
                isAlone = false;
                end = positions is not null && positions.TryGetValue(member, out var position) ? Math.Min(end, position.Leo) : 0;
                if (end == 0)
                    break;
            }

            foreach (var (_, position) in positions ?? [])
            {
                if (position.IsJoining && DateTimeOffset.UtcNow - position.LastUpdate <= ReplicaLagTimeMax())
                {
                    isAlone = false;
                    end = Math.Min(end, position.Leo);
                }
            }

            if (isAlone)
            {
                log.ReleaseHighWatermark();
            }
            else
            {
                log.HoldHighWatermark();
                log.AdvanceHighWatermark(end);
            }

            partitionState.HighWatermark = replica.HighWatermark = log.HighWatermark;
        }

        CompletePendingAcks(tp, log.HighWatermark);
    }

    /// <summary>
    /// Register a pending produce request waiting for acknowledgment.
    /// </summary>
    public void RegisterPendingAck(TopicPartition tp, long offset, TaskCompletionSource<bool> tcs)
    {
        var pending = _pendingAcks.GetOrAdd(tp, _ => new PendingProduceAcks());
        pending.Add(offset, tcs);
    }

    /// <summary>
    /// Drops a registration that will never be awaited because the producer's timeout elapsed.
    /// </summary>
    /// <remarks>
    /// Without this the entry would sit in the partition's table until the high watermark happened
    /// to pass it — which, for the very case that produces timeouts (followers gone), is never. The
    /// waiter is abandoned, so this is purely about not accumulating dead registrations.
    /// </remarks>
    public void CancelPendingAck(TopicPartition tp, long offset, TaskCompletionSource<bool> tcs)
    {
        if (_pendingAcks.TryGetValue(tp, out var pending))
        {
            pending.Remove(offset, tcs);
        }
    }

    /// <summary>
    /// Complete pending acks up to the given offset.
    /// </summary>
    private void CompletePendingAcks(TopicPartition tp, long upToOffset)
    {
        if (_pendingAcks.TryGetValue(tp, out var pending))
        {
            pending.Complete(upToOffset);
        }
    }

    /// <summary>
    /// Get high watermark for a partition.
    /// </summary>
    public long GetHighWatermark(TopicPartition tp)
    {
        return _logManager.GetLog(tp)?.HighWatermark ?? _clusterState.GetPartitionState(tp)?.HighWatermark ?? 0;
    }

    private PartitionReplica GetOrCreateLocalReplica(TopicPartition tp)
    {
        return _localReplicas.GetOrAdd(tp, _ => new PartitionReplica
        {
            TopicPartition = tp,
            BrokerId = _config.BrokerId
        });
    }

    private async Task IsrCheckLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(10), ct);

                // Check each leader partition for lagging followers
                foreach (var tp in _clusterState.GetLeaderPartitions(_config.BrokerId))
                {
                    CheckIsrForPartition(tp);
                }

                _logManager.SavePartitionStates();
                await DeleteRetiredLogsAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogIsrCheckError(ex);
            }
        }
    }

    /// <summary>
    /// Periodic ISR maintenance for a partition this broker leads: the leader belongs in its own
    /// ISR, and a follower that has stopped reporting has to leave it.
    /// </summary>
    /// <remarks>
    /// The lag-based shrink in <see cref="UpdateFollowerFetchPosition"/> is driven by an INCOMING
    /// fetch, so it can only ever catch a follower that is slow but alive. A follower that dies
    /// stops fetching altogether and would stay in the ISR forever — which also pins the high
    /// watermark, because a member that never reports contributes a LEO of 0. Silence is what this
    /// check is for.
    /// </remarks>
    internal void CheckIsrForPartition(TopicPartition tp)
    {
        var partitionState = _clusterState.GetPartitionState(tp);
        if (partitionState == null)
            return;

        // A leader whose log directory has failed serves its followers nothing, so their silence is its own failure,
        // not theirs (#162). Shrinking the ISR to itself would leave the controller no in-sync successor to move the
        // leadership to.
        if (_logManager.IsLogDirOffline(tp))
            return;

        // For now, just ensure leader is always in ISR
        if (!partitionState.Isr.Contains(_config.BrokerId))
        {
            _clusterState.AddToIsr(tp, _config.BrokerId);
        }

        var followerLeos = _followerLeos.GetOrAdd(tp, _ => new ConcurrentDictionary<int, FollowerPosition>());
        var now = DateTimeOffset.UtcNow;
        var shrank = false;

        foreach (var isrBrokerId in _clusterState.GetIsrSnapshot(tp))
        {
            if (isrBrokerId == _config.BrokerId)
                continue;

            // No record yet means this follower has not been observed since we started leading —
            // not that it is dead. Start its clock here instead of evicting it, so a replica that
            // is still coming up gets the same grace window as one that fell silent.
            if (!followerLeos.TryGetValue(isrBrokerId, out var state))
            {
                followerLeos[isrBrokerId] = new(0L, now, IsJoining: false);
                continue;
            }

            if (now - state.LastUpdate <= ReplicaLagTimeMax())
                continue;

            if (_clusterState.RemoveFromIsr(tp, isrBrokerId))
            {
                _metrics?.RecordReplicaLeftIsr(tp.Topic, tp.Partition);
                shrank = true;
                LogFollowerExpiredFromIsr(tp.Topic, tp.Partition, isrBrokerId,
                    (long)(now - state.LastUpdate).TotalMilliseconds);
            }
        }

        if (!shrank && _isrUnreported.ContainsKey(tp))
            ReportIsr(tp, partitionState.LeaderEpoch);

        if (shrank)
        {
            NotifyIsrChanged(tp, partitionState.LeaderEpoch);
        }

        // The watermark was held down by the member that just left, or by a follower that fell silent before it joined;
        // let it move now rather than at the next fetch, which for a partition whose only follower died may never come.
        UpdateHighWatermark(tp);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Removed silent follower {BrokerId} from ISR for {Topic}-{Partition} (no fetch for {ElapsedMs}ms)")]
    private partial void LogFollowerExpiredFromIsr(string topic, int partition, int brokerId, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "Stopped replicating into offline log directory {Path} ({DirectoryId})")]
    private partial void LogStoppedReplicatingOfflineDirectory(string path, Guid directoryId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Not taking up {Topic}-{Partition}: its log directory is offline")]
    private partial void LogTransitionIgnoredOffline(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "ReplicaManager started for broker {BrokerId}")]
    private partial void LogReplicaManagerStarted(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Became leader for {Topic}-{Partition} (epoch={LeaderEpoch})")]
    private partial void LogBecameLeader(string topic, int partition, int leaderEpoch);

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Topic}-{Partition} has no leader (epoch={LeaderEpoch}): its last in-sync replica is gone, and this replica is not in sync")]
    private partial void LogHasNoLeader(string topic, int partition, int leaderEpoch);

    [LoggerMessage(Level = LogLevel.Information, Message = "Became follower for {Topic}-{Partition} (leader={LeaderId}, epoch={LeaderEpoch})")]
    private partial void LogBecameFollower(string topic, int partition, int leaderId, int leaderEpoch);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Follower {FollowerId} removed from ISR for {Topic}-{Partition} (lag={Lag})")]
    private partial void LogFollowerRemovedFromIsr(string topic, int partition, int followerId, long lag);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to notify controller of ISR change for {Topic}-{Partition}")]
    private partial void LogIsrNotifyFailed(string topic, int partition, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "A leadership handler failed for {Topic}-{Partition}")]
    private partial void LogLeadershipHandlerFailed(string topic, int partition, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in ISR check loop")]
    private partial void LogIsrCheckError(Exception ex);
}

/// <summary>
/// Tracks pending produce acknowledgments for a partition.
/// </summary>
internal sealed class PendingProduceAcks
{
    private readonly SortedDictionary<long, List<TaskCompletionSource<bool>>> _pending = new();
    private readonly object _lock = new();

    public void Add(long offset, TaskCompletionSource<bool> tcs)
    {
        lock (_lock)
        {
            if (!_pending.TryGetValue(offset, out var list))
            {
                list = [];
                _pending[offset] = list;
            }
            list.Add(tcs);
        }
    }

    public void Remove(long offset, TaskCompletionSource<bool> tcs)
    {
        lock (_lock)
        {
            if (!_pending.TryGetValue(offset, out var list))
            {
                return;
            }

            list.Remove(tcs);
            if (list.Count == 0)
            {
                _pending.Remove(offset);
            }
        }
    }

    public void Complete(long upToOffset)
    {
        List<TaskCompletionSource<bool>> toComplete = [];

        lock (_lock)
        {
            var completed = _pending.Keys.Where(o => o <= upToOffset).ToList();
            foreach (var offset in completed)
            {
                if (_pending.TryGetValue(offset, out var list))
                {
                    toComplete.AddRange(list);
                    _pending.Remove(offset);
                }
            }
        }

        foreach (var tcs in toComplete)
        {
            tcs.TrySetResult(true);
        }
    }
}
