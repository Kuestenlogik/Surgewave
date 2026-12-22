using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

// A voter keeps its own entry of the voter set true (#347, #356).
public sealed partial class ClusterController
{
    private static readonly TimeSpan OwnVoterFirstRetry = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan OwnVoterLongestRetry = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Tells the leader of the metadata log the directory and the replication endpoint this node runs with, as soon
    /// as the node knows a leader. The leader holds them against the node's entry of the voter set and writes a new
    /// one where the entry says something else.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Not after the log is caught up with, and so without a look at the entry: the other nodes dial a voter at the
    /// endpoint its entry names, and one that is at another place may wait for the log until its entry says so.
    /// A node that does not vote says it too — it cannot know that it does not — and the leader has nothing to write.
    /// </para>
    /// <para>
    /// It holds up nothing: the broker becomes ready on its own. It is said again while no leader took it: when the
    /// leadership has changed, or after a pause, since a leader that has just been elected takes no change of the
    /// voters until it has committed in its term. A statement that was refused is logged and left.
    /// </para>
    /// </remarks>
    private async Task KeepOwnVoterEntryAsync(Raft.RaftNode raftNode, CancellationToken ct)
    {
        try
        {
            var statement = Raft.OwnVoterEntry.Statement(_config.BrokerId, _localDirectoryId, _config.Host, _config.ReplicationPort);
            var pause = OwnVoterFirstRetry;
            while (true)
            {
                // Listened for before the leader is looked at, so that a change during the request is not missed.
                var leadershipChanged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                void OnLeadershipChanged(Raft.RaftLeadership leadership) => leadershipChanged.TrySetResult();
                raftNode.LeadershipChanged += OnLeadershipChanged;
                try
                {
                    if (raftNode.Leadership.LeaderId is null)
                    {
                        await leadershipChanged.Task.WaitAsync(ct).ConfigureAwait(false);
                        continue;
                    }

                    var result = await ChangeVoterAsync(statement, ct).ConfigureAwait(false);
                    switch (result)
                    {
                        case { Outcome: Raft.VoterChangeOutcome.NotLeader or Raft.VoterChangeOutcome.TimedOut }:
                            LogOwnVoterEntryNotTaken(_config.BrokerId, result.Outcome, result.Message);
                            break;
                        case { Outcome: Raft.VoterChangeOutcome.Done, Message: { } nothingToChange }:
                            LogOwnVoterEntryKept(_config.BrokerId, nothingToChange);
                            return;
                        case { Outcome: Raft.VoterChangeOutcome.VoterNotFound }:
                            LogVotesUnderAnotherDirectory(_config.BrokerId, _localDirectoryId);
                            return;
                        default:
                            LogOwnVoterEntryUpdated(
                                _config.BrokerId, _config.Host, _config.ReplicationPort, _localDirectoryId, result.Outcome, result.Message);
                            return;
                    }

                    await Task.WhenAny(leadershipChanged.Task, Task.Delay(pause, ct)).ConfigureAwait(false);
                    ct.ThrowIfCancellationRequested();
                    pause = pause * 2 < OwnVoterLongestRetry ? pause * 2 : OwnVoterLongestRetry;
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
        catch (ObjectDisposedException)
        {
            // The node stopped first.
        }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Node {NodeId} is a voter of the metadata log under another directory than {DirectoryId}, the one it runs with: its entry of the voter set is left as it is")]
    private partial void LogVotesUnderAnotherDirectory(int nodeId, Guid directoryId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Node {NodeId} told the leader that it is a voter at {Host}:{Port} with directory {DirectoryId}: {Outcome} {Reason}")]
    private partial void LogOwnVoterEntryUpdated(
        int nodeId, string host, int port, Guid directoryId, Raft.VoterChangeOutcome outcome, string? reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Node {NodeId} told the leader where it is; nothing to write: {Reason}")]
    private partial void LogOwnVoterEntryKept(int nodeId, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Node {NodeId} told where it is and no leader took it: {Outcome} {Reason}. It is said again")]
    private partial void LogOwnVoterEntryNotTaken(int nodeId, Raft.VoterChangeOutcome outcome, string? reason);
}
