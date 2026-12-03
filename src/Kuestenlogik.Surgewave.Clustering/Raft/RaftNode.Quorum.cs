using System.Collections.Concurrent;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// One replica of the metadata log as its leader knows it.
/// </summary>
/// <param name="NodeId">The node.</param>
/// <param name="LogEndOffset">
/// How many entries of the log the node holds, -1 where the leader has not heard from it in its term. The log's
/// indexes start at 1, so the index of a node's last entry is the offset behind it.
/// </param>
/// <param name="LastFetchTimestamp">
/// When the node last answered the leader, in milliseconds since the epoch; -1 for the leader itself and for a node
/// that has not answered in this term. The leader pushes the log, so an answered AppendEntries is what a fetch is
/// in Kafka's quorum.
/// </param>
/// <param name="LastCaughtUpTimestamp">
/// When the leader last sent the node everything it had and the node held it, in milliseconds since the epoch: the
/// time of the sending. The current time for the leader, -1 for a node that has not caught up in this term.
/// </param>
public readonly record struct QuorumReplica(int NodeId, long LogEndOffset, long LastFetchTimestamp, long LastCaughtUpTimestamp);

/// <summary>
/// The quorum of the metadata log, as DescribeQuorum reports it (#340).
/// </summary>
/// <param name="LeaderId">The leader, -1 where none is known.</param>
/// <param name="LeaderEpoch">The term.</param>
/// <param name="HighWatermark">The offset behind the last committed entry.</param>
/// <param name="Voters">The nodes that decide, this node among them where it votes.</param>
/// <param name="Observers">The nodes that receive the log without deciding it.</param>
/// <param name="VoterSet">
/// The voter set of the leader's log, with the directory and the endpoints each voter was added with (#347); null
/// while the voters are those of the configuration. The leader's, as the rest of the description: a broker that is
/// asked may hold the entry of a change a moment after the leader has committed it.
/// </param>
public sealed record QuorumDescription(
    int LeaderId, int LeaderEpoch, long HighWatermark, IReadOnlyList<QuorumReplica> Voters, IReadOnlyList<QuorumReplica> Observers,
    RaftConfiguration? VoterSet = null);

public sealed partial class RaftNode
{
    // When each node last answered an AppendEntries of this leader, and when it last held everything the leader had
    // when it sent: both of this term, emptied when the node takes office.
    private readonly ConcurrentDictionary<int, DateTimeOffset> _peerAnswered = new();
    private readonly ConcurrentDictionary<int, DateTimeOffset> _peerCaughtUp = new();

    /// <summary>
    /// The quorum as this node knows it, null unless it leads: only the leader knows how far each replica is
    /// (#340). A follower answered for the others with what it had left from a term it led, or with nothing.
    /// </summary>
    /// <param name="now">The time the answer is given at, which is when the leader is caught up with itself.</param>
    public QuorumDescription? DescribeQuorum(DateTimeOffset now)
    {
        lock (_lock)
        {
            if (_state != RaftState.Leader)
                return null;

            var voters = new List<QuorumReplica>();
            var observers = new List<QuorumReplica>();
            var self = new QuorumReplica(NodeId, LastLogIndex, -1, now.ToUnixTimeMilliseconds());
            (IsVoter ? voters : observers).Add(self);

            // The voter set says who votes, whether or not the cluster state has a broker for the node: a voter
            // that has not registered yet, or a controller that is no broker, was left out.
            foreach (var voterId in _voterSet.VoterIds)
            {
                if (voterId != NodeId)
                    voters.Add(Describe(voterId));
            }

            foreach (var observerId in ObserverIds)
                observers.Add(Describe(observerId));

            voters.Sort(static (a, b) => a.NodeId.CompareTo(b.NodeId));
            observers.Sort(static (a, b) => a.NodeId.CompareTo(b.NodeId));
            return new QuorumDescription(NodeId, _currentTerm, _commitIndex, voters, observers, _logVoters);
        }
    }

    private QuorumReplica Describe(int nodeId)
    {
        var answered = _peerAnswered.TryGetValue(nodeId, out var at);
        return new QuorumReplica(
            nodeId,
            answered && _matchIndex.TryGetValue(nodeId, out var matched) ? matched : -1,
            answered ? at.ToUnixTimeMilliseconds() : -1,
            _peerCaughtUp.TryGetValue(nodeId, out var caughtUp) ? caughtUp.ToUnixTimeMilliseconds() : -1);
    }
}
