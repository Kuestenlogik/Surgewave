using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// The moves of partitions between brokers, as this broker sees them: it hands a plan to the controller, brings the
/// moves that are ready to their end while this broker is the controller, and reports how far each one is.
/// </summary>
/// <remarks>
/// What is moved is in the metadata log (<see cref="ClusterController.ReassignPartitionAsync"/>), so every broker
/// lists the same moves. What is kept here is the report: when a move was first seen, and how one ended.
/// </remarks>
public sealed partial class PartitionReassignmentManager : IAsyncDisposable
{
    private readonly ILogger<PartitionReassignmentManager> _logger;
    private readonly ClusterState _clusterState;
    private readonly ClusterController _clusterController;
    private readonly ReplicaManager _replicaManager;
    private readonly LogManager _logManager;

    private readonly ConcurrentDictionary<TopicPartition, PartitionReassignmentState> _reassignments = new();
    private readonly Kuestenlogik.Surgewave.Core.Util.ChangeSignal _movesEnded = new();

    /// <summary>
    /// Completes when the next move this broker follows is over: at its target, refused or taken back (#332). Take it
    /// before looking at the reports, then await it.
    /// </summary>
    public Task MovesEnded => _movesEnded.Next;

    private CancellationTokenSource? _cts;
    private int _disposed;
    private Task? _monitorTask;

    /// <summary>Creates the manager that moves the replicas of partitions between brokers.</summary>
    public PartitionReassignmentManager(
        ILogger<PartitionReassignmentManager> logger,
        ClusterState clusterState,
        ClusterController clusterController,
        ReplicaManager replicaManager,
        LogManager logManager,
        ClusteringConfig config)
    {
        _logger = logger;
        _clusterState = clusterState;
        _clusterController = clusterController;
        _replicaManager = replicaManager;
        _logManager = logManager;
        ArgumentNullException.ThrowIfNull(config);
    }

    /// <summary>
    /// Starts to follow the moves: with every change of a partition, and every second.
    /// </summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var ct = _cts.Token;
        _monitorTask = Task.Run(() => FollowMovesAsync(ct), CancellationToken.None);
        return Task.CompletedTask;
    }

    /// <summary>
    /// The moves under way in the cluster, whichever broker they were asked of.
    /// </summary>
    public IReadOnlyList<PartitionReassignmentState> GetActiveReassignments()
        => [.. _clusterState.PartitionsInReassignment().Select(Report)];

    /// <summary>
    /// Get reassignment state for a specific partition: of the move under way, or of the last one this broker has seen.
    /// </summary>
    public PartitionReassignmentState? GetReassignment(TopicPartition tp)
        => _clusterState.PartitionsInReassignment().FirstOrDefault(m => m.Partition == tp) is { } move
            ? Report(move)
            : _reassignments.GetValueOrDefault(tp);

    /// <summary>
    /// Begins the moves of a plan. A partition whose move is refused is reported as failed, with the reason.
    /// </summary>
    /// <returns>False when this broker is not the controller and nothing was begun.</returns>
    public async Task<bool> ExecuteReassignmentAsync(ReassignmentPlan plan, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(plan);
        if (!_clusterController.IsController)
        {
            LogNotController();
            return false;
        }

        foreach (var assignment in plan.Partitions)
        {
            var tp = new TopicPartition { Topic = assignment.Topic, Partition = assignment.Partition };
            await ReassignAsync(tp, assignment.Replicas, ct).ConfigureAwait(false);
        }

        return true;
    }

    /// <summary>
    /// Begins to move one partition to the replicas <paramref name="target"/>; without one, takes the move under way
    /// back. The answer is the controller's (<see cref="ClusterController.ReassignPartitionAsync"/>).
    /// </summary>
    public async Task<ClusterRpcStatus> ReassignAsync(TopicPartition tp, IReadOnlyList<int>? target, CancellationToken ct)
    {
        var before = _clusterState.ReplicasOf(tp);
        var status = await _clusterController.ReassignPartitionAsync(tp, target, ct).ConfigureAwait(false);
        if (status == ClusterRpcStatus.NotController)
            return status;

        if (target is null)
        {
            if (status == ClusterRpcStatus.None && _reassignments.TryGetValue(tp, out var takenBack))
                End(takenBack, ReassignmentStatus.Cancelled);
            return status;
        }

        var report = new PartitionReassignmentState
        {
            Topic = tp.Topic,
            Partition = tp.Partition,
            OriginalReplicas = [.. before],
            TargetReplicas = [.. target],
            AddingReplicas = [.. target.Except(before)],
            RemovingReplicas = [.. before.Except(target)],
            Status = ReassignmentStatus.Adding,
            StartedAt = DateTimeOffset.UtcNow,
        };
        _reassignments[tp] = report;
        if (status != ClusterRpcStatus.None)
        {
            report.ErrorMessage = Refusal(status, tp, target);
            End(report, ReassignmentStatus.Failed);
            LogReassignmentRefused(tp.Topic, tp.Partition, string.Join(",", target), report.ErrorMessage);
        }

        return status;
    }

    private string Refusal(ClusterRpcStatus status, TopicPartition tp, IReadOnlyList<int> target) => status switch
    {
        ClusterRpcStatus.UnknownTopicOrPartition => $"Partition {tp} is not known",
        ClusterRpcStatus.InvalidReplicaAssignment when target.Count == 0 => "The replica assignment is empty",
        ClusterRpcStatus.InvalidReplicaAssignment when target.FirstOrDefault(b => !_clusterState.Brokers.ContainsKey(b), -1) is >= 0 and var unknown =>
            $"The replica assignment names broker {unknown}, which the cluster does not have",
        ClusterRpcStatus.InvalidReplicaAssignment => "The replica assignment names a broker twice",
        ClusterRpcStatus.RequestTimedOut => "The controller could not commit the reassignment in time",
        _ => $"The reassignment was refused: {status}",
    };

    /// <summary>
    /// Generate a reassignment plan for rebalancing topics across brokers.
    /// </summary>
    public ReassignmentPlan GenerateReassignmentPlan(IEnumerable<string> topics, IEnumerable<int> brokerIds)
    {
        var plan = new ReassignmentPlan { Version = 1, Partitions = [] };
        var brokerList = brokerIds.OrderBy(id => id).ToList();

        if (brokerList.Count == 0)
        {
            LogNoBrokersForReassignment();
            return plan;
        }

        foreach (var topic in topics)
        {
            var topicMeta = _clusterState.GetTopic(topic);
            if (topicMeta == null) continue;

            var partitionStates = _clusterState.PartitionStates
                .Where(kv => kv.Key.Topic == topic)
                .OrderBy(kv => kv.Key.Partition)
                .ToList();

            foreach (var (tp, state) in partitionStates)
            {
                var replicationFactor = state.Replicas.Count;
                var newReplicas = new List<int>();

                // Round-robin assignment starting from partition offset
                var startIndex = tp.Partition % brokerList.Count;
                for (int i = 0; i < Math.Min(replicationFactor, brokerList.Count); i++)
                {
                    var idx = (startIndex + i) % brokerList.Count;
                    newReplicas.Add(brokerList[idx]);
                }

                // Only add to plan if replicas are different
                if (!state.Replicas.SequenceEqual(newReplicas))
                {
                    plan.Partitions.Add(new PartitionReassignment
                    {
                        Topic = topic,
                        Partition = tp.Partition,
                        Replicas = newReplicas
                    });
                }
            }
        }

        return plan;
    }

    /// <summary>
    /// Get a summary of all reassignment progress.
    /// </summary>
    public ReassignmentSummary GetSummary()
    {
        FollowReports();
        var all = _reassignments.Values.ToList();
        var pending = all.Count(r => r.Status == ReassignmentStatus.Pending);
        var inProgress = all.Count(r => r.Status is ReassignmentStatus.Adding
            or ReassignmentStatus.Syncing or ReassignmentStatus.Completing);
        var completed = all.Count(r => r.Status == ReassignmentStatus.Completed);
        var failed = all.Count(r => r.Status == ReassignmentStatus.Failed);

        var totalBytes = all.Sum(r => r.TotalBytes);
        var bytesReplicated = all.Sum(r => r.BytesReplicated);
        var overallProgress = totalBytes > 0 ? (int)(bytesReplicated * 100 / totalBytes) : 0;

        return new ReassignmentSummary
        {
            TotalPartitions = all.Count,
            Pending = pending,
            InProgress = inProgress,
            Completed = completed,
            Failed = failed,
            OverallProgressPercent = overallProgress
        };
    }

    /// <summary>
    /// Takes the move of a partition back: the replicas it brings in go, the others stay. False where none is under
    /// way, or this broker is not the controller.
    /// </summary>
    public async Task<bool> CancelReassignmentAsync(TopicPartition tp, CancellationToken ct = default)
        => await ReassignAsync(tp, target: null, ct).ConfigureAwait(false) == ClusterRpcStatus.None;

    /// <summary>
    /// Clear completed reassignments from tracking.
    /// </summary>
    public int ClearCompleted()
    {
        var toRemove = _reassignments
            .Where(kv => kv.Value.Status is ReassignmentStatus.Completed
                or ReassignmentStatus.Failed or ReassignmentStatus.Cancelled)
            .Select(kv => kv.Key)
            .ToList();

        foreach (var tp in toRemove)
        {
            _reassignments.TryRemove(tp, out _);
        }

        return toRemove.Count;
    }

    private async Task FollowMovesAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            // Taken before the look, so a change during it is not missed.
            var changed = _clusterState.PartitionsChanged;
            try
            {
                await _clusterController.CompleteReassignmentsAsync(ct).ConfigureAwait(false);
                FollowReports();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogMonitorError(ex);
            }

            try
            {
                await changed.WaitAsync(TimeSpan.FromSeconds(1), ct).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Looked at again regardless: an election that failed is tried again.
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    // Keeps a report of each move under way, and ends those of the moves that are not any more.
    private void FollowReports()
    {
        // The reports before the moves: a report is filed once its move is in the state, so one that is here and whose
        // move is not found is of a move that is over. Taken after it, the report of a move that began in between was
        // ended as taken back.
        var reports = _reassignments.ToArray();
        var moving = _clusterState.PartitionsInReassignment();
        foreach (var move in moving)
            Report(move);

        var partitions = moving.Select(m => m.Partition).ToHashSet();
        foreach (var (tp, report) in reports)
        {
            if (partitions.Contains(tp) || IsOver(report))
                continue;

            var replicas = _clusterState.ReplicasOf(tp);
            if (replicas.Count == 0)
            {
                report.ErrorMessage = "The partition is gone";
                End(report, ReassignmentStatus.Failed);
            }
            else
            {
                // Ended some other way than at its target, it was taken back.
                End(report, replicas.SequenceEqual(report.TargetReplicas) ? ReassignmentStatus.Completed : ReassignmentStatus.Cancelled);
            }
        }
    }

    private static bool IsOver(PartitionReassignmentState report)
        => report.Status is ReassignmentStatus.Completed or ReassignmentStatus.Failed or ReassignmentStatus.Cancelled;

    private void End(PartitionReassignmentState report, ReassignmentStatus how)
    {
        report.Status = how;
        report.CompletedAt = DateTimeOffset.UtcNow;
        if (how == ReassignmentStatus.Completed)
            report.BytesReplicated = report.TotalBytes;

        _movesEnded.Notify();
    }

    // The report of a move under way, brought up to date.
    private PartitionReassignmentState Report(PartitionInReassignment move)
    {
        var report = _reassignments.AddOrUpdate(
            move.Partition,
            _ => New(),
            (_, known) => !IsOver(known) && known.TargetReplicas.SequenceEqual(move.Target) ? known : New());

        var logSize = _logManager.GetLog(move.Partition)?.TotalSize ?? 0;
        report.TotalBytes = logSize * move.Adding.Count;
        report.BytesReplicated = (long)move.Adding.Sum(broker => logSize * Reached(broker));
        report.Status = move.CanBeCompleted
            ? ReassignmentStatus.Completing
            : move.Adding.Any(broker => Reached(broker) > 0) ? ReassignmentStatus.Syncing : ReassignmentStatus.Adding;
        return report;

        PartitionReassignmentState New() => new()
        {
            Topic = move.Partition.Topic,
            Partition = move.Partition.Partition,
            OriginalReplicas = [.. move.Replicas.Except(move.Adding)],
            TargetReplicas = [.. move.Target],
            AddingReplicas = [.. move.Adding],
            RemovingReplicas = [.. move.Removing],
            Status = ReassignmentStatus.Adding,
            StartedAt = DateTimeOffset.UtcNow,
        };

        // The share of the log a replica has: known to the leader alone until the replica is in sync.
        double Reached(int broker)
            => move.Isr.Contains(broker) ? 1
                : _replicaManager.LogEndOffsets(move.Partition, broker) is { Leader: > 0 } offsets
                    ? Math.Clamp((double)offsets.Follower / offsets.Leader, 0, 1)
                    : 0;
    }

    /// <summary>
    /// Stops the monitor. Once: a second call finds nothing to stop.
    /// </summary>
    /// <remarks>
    /// The shipped host resolves this from its services and disposes it in its own cleanup, and the host's service
    /// provider disposes it again. The second call cancelled a token source the first had disposed, and that
    /// ObjectDisposedException ended the broker process with an unhandled exception instead of 0 (#304).
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _cts?.Cancel();

        if (_monitorTask != null)
        {
            try { await _monitorTask.ConfigureAwait(false); } catch (OperationCanceledException) { }
        }

        _cts?.Dispose();
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cannot execute reassignment: not controller")]
    private partial void LogNotController();

    [LoggerMessage(Level = LogLevel.Warning, Message = "The move of {Topic}-{Partition} to replicas [{Target}] is refused: {Reason}")]
    private partial void LogReassignmentRefused(string topic, int partition, string target, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No brokers specified for reassignment")]
    private partial void LogNoBrokersForReassignment();

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in reassignment monitor loop")]
    private partial void LogMonitorError(Exception ex);
}
