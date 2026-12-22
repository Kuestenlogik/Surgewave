using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Moving a partition's replicas (#249). Both ends of a move are entries of the metadata log: the first gives the
/// partition the new replicas beside the old ones, the second takes the old ones out once the new ones are in sync.
/// A controller elected in between finds the move in its cluster state and brings it to its end.
/// </summary>
/// <remarks>
/// The rules are those of Kafka's controller (KIP-455). The moves used to be kept in the memory of the broker that was
/// asked, where nothing carried them out; had it been started, it would have changed this one broker's view alone.
/// </remarks>
public sealed partial class ClusterController
{
    private readonly OneAtATime _reassignments = new();

    /// <summary>
    /// Begins to move a partition to the replicas <paramref name="target"/>, the first of them the preferred leader,
    /// in place of a move under way. Without a target the move under way is taken back.
    /// </summary>
    /// <returns><see cref="ClusterRpcStatus.None"/> once the change is committed; the move itself goes on after that.</returns>
    public Task<ClusterRpcStatus> ReassignPartitionAsync(TopicPartition tp, IReadOnlyList<int>? target, CancellationToken ct)
        => _reassignments.RunAsync(() => ReassignInTurnAsync(tp, target, ct));

    private async Task<ClusterRpcStatus> ReassignInTurnAsync(TopicPartition tp, IReadOnlyList<int>? target, CancellationToken ct)
    {
        if (!_isController)
        {
            LogNotController("AlterPartitionReassignments");
            return ClusterRpcStatus.NotController;
        }

        if (_clusterState.GetPartitionState(tp) is not { } state)
            return ClusterRpcStatus.UnknownTopicOrPartition;

        var current = _clusterState.ReplicasOf(tp);
        if (target is null)
            return await TakeBackAsync(tp, state, current, ct).ConfigureAwait(false);

        if (target.Count == 0 || target.Distinct().Count() != target.Count || target.Any(b => !_clusterState.Brokers.ContainsKey(b)))
            return ClusterRpcStatus.InvalidReplicaAssignment;

        // A replica an earlier move was still bringing in goes on being brought in, or goes out at once with the others.
        var adding = target.Where(b => !current.Contains(b) || state.AddingReplicas.Contains(b)).ToList();
        var removing = current.Where(b => !target.Contains(b)).ToList();
        if (!state.IsReassigning && adding.Count == 0 && removing.Count == 0)
        {
            // The same replicas: at most their order changes, and with it the preferred leader.
            return current.SequenceEqual(target)
                ? ClusterRpcStatus.None
                : await CommitReplicasAsync(tp, state, target, [], [], ct).ConfigureAwait(false);
        }

        var status = await CommitReplicasAsync(tp, state, [.. target, .. removing], adding, removing, ct).ConfigureAwait(false);
        if (status == ClusterRpcStatus.None)
        {
            LogReassignmentBegun(tp.Topic, tp.Partition, string.Join(",", current), string.Join(",", target));
            await CompleteInTurnAsync(tp, ct).ConfigureAwait(false);
        }

        return status;
    }

    // As Kafka's PartitionReassignmentRevert: the replicas brought in go, the others stay.
    private async Task<ClusterRpcStatus> TakeBackAsync(
        TopicPartition tp, PartitionState state, IReadOnlyList<int> current, CancellationToken ct)
    {
        if (!state.IsReassigning)
            return ClusterRpcStatus.NoReassignmentInProgress;

        var kept = current.Where(b => !state.AddingReplicas.Contains(b)).ToList();
        var isr = _clusterState.GetIsrSnapshot(tp);

        // None of the replicas from before is in sync any more: going back to them would lose what the new ones have.
        if (!kept.Exists(isr.Contains))
            return ClusterRpcStatus.InvalidReplicaAssignment;

        if (!await LedByOneOfAsync(tp, kept, ct).ConfigureAwait(false))
            return ClusterRpcStatus.EligibleLeadersNotAvailable;

        var status = await CommitReplicasAsync(tp, state, kept, [], [], ct).ConfigureAwait(false);
        if (status == ClusterRpcStatus.None)
            LogReassignmentTakenBack(tp.Topic, tp.Partition, string.Join(",", kept));
        return status;
    }

    /// <summary>
    /// Brings every move to its end whose new replicas are in sync: the partition is led by one that stays, and the
    /// others are taken out. A move that has to wait is looked at again with the next change.
    /// </summary>
    public async Task CompleteReassignmentsAsync(CancellationToken ct)
    {
        if (!_isController)
            return;

        foreach (var move in _clusterState.PartitionsInReassignment())
        {
            if (move.CanBeCompleted)
                await _reassignments.RunAsync(() => CompleteInTurnAsync(move.Partition, ct)).ConfigureAwait(false);
        }
    }

    private async Task<bool> CompleteInTurnAsync(TopicPartition tp, CancellationToken ct)
    {
        // Looked at again in its turn: another request may have changed the move since.
        if (_clusterState.PartitionsInReassignment().FirstOrDefault(m => m.Partition == tp) is not { CanBeCompleted: true } move
            || _clusterState.GetPartitionState(tp) is not { } state)
        {
            return false;
        }

        if (!await LedByOneOfAsync(tp, move.Target, ct).ConfigureAwait(false))
            return false;
        if (await CommitReplicasAsync(tp, state, move.Target, [], [], ct).ConfigureAwait(false) != ClusterRpcStatus.None)
            return false;

        LogReassignmentDone(tp.Topic, tp.Partition, string.Join(",", move.Target));
        return true;
    }

    // The partition is led by one of these replicas, elected now if it is another; one without a leader stays so.
    private async Task<bool> LedByOneOfAsync(TopicPartition tp, IReadOnlyList<int> replicas, CancellationToken ct)
    {
        if (_clusterState.GetPartitionState(tp) is not { } state)
            return false;
        if (state.LeaderBrokerId < 0 || replicas.Contains(state.LeaderBrokerId))
            return true;

        var isr = _clusterState.GetIsrSnapshot(tp);
        var next = replicas.Where(b => isr.Contains(b) && IsEligibleLeader(b)).Cast<int?>().FirstOrDefault();
        return next is not null
            && await ElectLeaderAsync(tp, next, ct).ConfigureAwait(false)
            && _clusterState.GetPartitionState(tp) is { } now && replicas.Contains(now.LeaderBrokerId);
    }

    private async Task<ClusterRpcStatus> CommitReplicasAsync(
        TopicPartition tp, PartitionState state, IReadOnlyList<int> replicas, List<int> adding, List<int> removing, CancellationToken ct)
    {
        var command = new PartitionAssignedCommand(
            tp.Topic, tp.Partition, [.. replicas], state.MinInSyncReplicas, Adding: adding, Removing: removing);
        var data = JsonSerializer.SerializeToUtf8Bytes(command, ClusteringJsonContext.Default.PartitionAssignedCommand);
        var index = await ProposeAsync(MetadataCommandType.PartitionAssigned, data, ct).ConfigureAwait(false);
        if (index < 0)
            return ClusterRpcStatus.NotController;

        if (await _raftNode!.WaitForCommitOfAsync(index, data, TimeSpan.FromSeconds(5), ct).ConfigureAwait(false))
            return ClusterRpcStatus.None;

        LogRaftCommitTimeout("PartitionAssigned", index);
        return ClusterRpcStatus.RequestTimedOut;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Moving {Topic}-{Partition} from replicas [{From}] to [{To}]")]
    private partial void LogReassignmentBegun(string topic, int partition, string from, string to);

    [LoggerMessage(Level = LogLevel.Information, Message = "Moved {Topic}-{Partition} to replicas [{Replicas}]")]
    private partial void LogReassignmentDone(string topic, int partition, string replicas);

    [LoggerMessage(Level = LogLevel.Information, Message = "The move of {Topic}-{Partition} is taken back; it keeps the replicas [{Replicas}]")]
    private partial void LogReassignmentTakenBack(string topic, int partition, string replicas);
}
