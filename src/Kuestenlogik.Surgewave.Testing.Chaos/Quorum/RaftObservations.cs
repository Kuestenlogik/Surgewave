using System.Collections.Immutable;
using Kuestenlogik.Surgewave.Clustering.Raft;

namespace Kuestenlogik.Surgewave.Testing.Chaos.Quorum;

/// <summary>An entry a node handed to its state machine, which a node does once the entry is committed.</summary>
/// <param name="NodeId">The node.</param>
/// <param name="Incarnation">Which start of the node: a node that restarts applies its log from the beginning.</param>
/// <param name="Index">The entry's index.</param>
/// <param name="Term">The term it was written in.</param>
/// <param name="CommandType">Its kind.</param>
/// <param name="Data">Its bytes.</param>
public sealed record AppliedEntry(int NodeId, int Incarnation, long Index, int Term, MetadataCommandType CommandType, byte[] Data);

/// <summary>A proposal whose proposer was told that it is committed.</summary>
/// <param name="Index">The index the leader gave it.</param>
/// <param name="Data">Its bytes, which no other proposal carries.</param>
public sealed record AcknowledgedProposal(long Index, byte[] Data);

/// <summary>A change of the voters whose requester was told that it is committed.</summary>
/// <param name="Kind">Addition or removal.</param>
/// <param name="NodeId">The voter.</param>
public sealed record AcknowledgedVoterChange(VoterChangeKind Kind, int NodeId);

/// <summary>
/// What a <see cref="RaftChaosQuorum"/> saw of its nodes: who claimed to lead which term, what each node applied,
/// and what the clients of the quorum were told. <see cref="RaftSafetyChecker"/> holds it against Raft's guarantees.
/// </summary>
public sealed class RaftObservations
{
    private readonly Lock _lock = new();
    private readonly List<(int Term, int LeaderId)> _leaderClaims = [];
    private readonly HashSet<(int Term, int LeaderId)> _claimed = [];
    private readonly List<AppliedEntry> _applied = [];
    private readonly List<AcknowledgedProposal> _acknowledged = [];
    private readonly List<AcknowledgedVoterChange> _voterChanges = [];
    private readonly Dictionary<int, long> _lastApplied = [];

    /// <summary>Creates the record of a quorum that starts with <paramref name="initialVoters"/>.</summary>
    public RaftObservations(IEnumerable<int> initialVoters)
    {
        ArgumentNullException.ThrowIfNull(initialVoters);
        InitialVoters = [.. initialVoters.Order()];
    }

    /// <summary>The voters the nodes were configured with.</summary>
    public ImmutableArray<int> InitialVoters { get; }

    /// <summary>Every pair of a term and a node that sent entries as the leader of that term.</summary>
    public IReadOnlyList<(int Term, int LeaderId)> LeaderClaims
    {
        get { lock (_lock) return [.. _leaderClaims]; }
    }

    /// <summary>The entries the nodes applied, in the order they did.</summary>
    public IReadOnlyList<AppliedEntry> Applied
    {
        get { lock (_lock) return [.. _applied]; }
    }

    /// <summary>The proposals that were answered as committed.</summary>
    public IReadOnlyList<AcknowledgedProposal> Acknowledged
    {
        get { lock (_lock) return [.. _acknowledged]; }
    }

    /// <summary>The changes of the voters that were answered as committed.</summary>
    public IReadOnlyList<AcknowledgedVoterChange> VoterChanges
    {
        get { lock (_lock) return [.. _voterChanges]; }
    }

    /// <summary>The index of the last entry <paramref name="nodeId"/> applied since it last started; 0 for none.</summary>
    public long LastApplied(int nodeId)
    {
        lock (_lock) return _lastApplied.GetValueOrDefault(nodeId);
    }

    /// <summary>Notes that <paramref name="leaderId"/> sent entries as the leader of <paramref name="term"/>.</summary>
    public void RecordLeaderClaim(int term, int leaderId)
    {
        lock (_lock)
        {
            if (_claimed.Add((term, leaderId)))
                _leaderClaims.Add((term, leaderId));
        }
    }

    /// <summary>Notes an entry a node applied.</summary>
    public void RecordApplied(AppliedEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        lock (_lock)
        {
            _applied.Add(entry);
            _lastApplied[entry.NodeId] = entry.Index;
        }
    }

    /// <summary>Notes that a node starts anew, with nothing applied.</summary>
    public void RecordStarted(int nodeId)
    {
        lock (_lock) _lastApplied[nodeId] = 0;
    }

    /// <summary>Notes a proposal that was answered as committed.</summary>
    public void RecordAcknowledged(AcknowledgedProposal proposal)
    {
        ArgumentNullException.ThrowIfNull(proposal);
        lock (_lock) _acknowledged.Add(proposal);
    }

    /// <summary>Notes a change of the voters that was answered as committed.</summary>
    public void RecordVoterChange(AcknowledgedVoterChange change)
    {
        ArgumentNullException.ThrowIfNull(change);
        lock (_lock) _voterChanges.Add(change);
    }
}
