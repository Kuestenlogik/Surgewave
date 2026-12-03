using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

// A voter keeps its own entry of the voter set true (#347).
public sealed partial class ClusterController
{
    /// <summary>
    /// Holds this node's entry of the voter set against the directory and the replication endpoint it runs with,
    /// once it has caught up with the metadata log, and asks the leader for the update where the entry is stale.
    /// </summary>
    /// <remarks>
    /// The cluster replicates to a broker at the endpoint it registered with, so a voter that moved is reached
    /// before its entry says where; the entry is what a description of the quorum names, and what another
    /// implementation of the protocol would dial. It holds up nothing — the broker is ready before. An update that
    /// found no leader or ran out of time is asked for again when the leadership of the log has changed, the entry
    /// held anew; one that was refused is logged and left.
    /// </remarks>
    private async Task KeepOwnVoterEntryAsync(Raft.RaftNode raftNode, CancellationToken ct)
    {
        try
        {
            while (true)
            {
                // Listened for before the entry is read, so that a change of leader during the request is not missed.
                var leadershipChanged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                void OnLeadershipChanged(Raft.RaftLeadership leadership) => leadershipChanged.TrySetResult();
                raftNode.LeadershipChanged += OnLeadershipChanged;
                try
                {
                    var (state, update) = Raft.OwnVoterEntry.Hold(
                        raftNode.VotersOfLog, _config.BrokerId, _localDirectoryId, _config.Host, _config.ReplicationPort);

                    if (state == Raft.OwnVoterEntryState.OtherDirectory)
                        LogVotesUnderAnotherDirectory(_config.BrokerId, _localDirectoryId);
                    if (update is null)
                        return;

                    var result = await ChangeVoterAsync(update, ct).ConfigureAwait(false);
                    LogOwnVoterEntryUpdated(
                        _config.BrokerId, _config.Host, _config.ReplicationPort, update.DirectoryId, result.Outcome, result.Message);
                    if (result.Outcome is not (Raft.VoterChangeOutcome.NotLeader or Raft.VoterChangeOutcome.TimedOut))
                        return;

                    await leadershipChanged.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                finally
                {
                    raftNode.LeadershipChanged -= OnLeadershipChanged;
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // The controller stopped first.
        }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Node {NodeId} is a voter of the metadata log under another directory than {DirectoryId}, the one it runs with: its entry of the voter set is left as it is")]
    private partial void LogVotesUnderAnotherDirectory(int nodeId, Guid directoryId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Node {NodeId} told the leader that it is a voter at {Host}:{Port} with directory {DirectoryId}: {Outcome} {Reason}")]
    private partial void LogOwnVoterEntryUpdated(
        int nodeId, string host, int port, Guid directoryId, Raft.VoterChangeOutcome outcome, string? reason);
}
