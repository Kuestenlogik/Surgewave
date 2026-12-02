using Kuestenlogik.Surgewave.Clustering.Raft;

namespace Kuestenlogik.Surgewave.Testing.Chaos.Quorum;

/// <summary>A guarantee of Raft that <see cref="RaftSafetyChecker"/> found broken in a <see cref="RaftObservations"/>.</summary>
public abstract record RaftViolation
{
    /// <summary>What went wrong, with what is needed to find it in the record.</summary>
    public abstract string Description { get; }

    /// <inheritdoc />
    public sealed override string ToString() => Description;
}

/// <summary>Two nodes sent entries as the leader of one term (election safety).</summary>
public sealed record TwoLeadersInOneTermViolation(int Term, int LeaderA, int LeaderB) : RaftViolation
{
    /// <inheritdoc />
    public override string Description => $"Term {Term} had two leaders: node {LeaderA} and node {LeaderB}.";
}

/// <summary>Two nodes applied different entries at one index (state machine safety).</summary>
public sealed record DivergentEntryViolation(long Index, AppliedEntry First, AppliedEntry Second) : RaftViolation
{
    /// <inheritdoc />
    public override string Description =>
        $"Index {Index} was applied as {First.CommandType} of term {First.Term} by node {First.NodeId} " +
        $"and as {Second.CommandType} of term {Second.Term} by node {Second.NodeId}.";
}

/// <summary>A node applied an entry at or before one it had applied already.</summary>
public sealed record AppliedOutOfOrderViolation(AppliedEntry Earlier, AppliedEntry Later) : RaftViolation
{
    /// <inheritdoc />
    public override string Description =>
        $"Node {Later.NodeId} applied index {Later.Index} after index {Earlier.Index}.";
}

/// <summary>A proposal was answered as committed and another entry, or none, stands at its index.</summary>
public sealed record AcknowledgedEntryLostViolation(AcknowledgedProposal Proposal, AppliedEntry? Found) : RaftViolation
{
    /// <inheritdoc />
    public override string Description => Found is null
        ? $"The proposal acknowledged at index {Proposal.Index} was applied by no node."
        : $"The proposal acknowledged at index {Proposal.Index} is not there: node {Found.NodeId} applied {Found.CommandType} of term {Found.Term}.";
}

/// <summary>One proposal was applied at two indexes.</summary>
public sealed record AppliedTwiceViolation(long FirstIndex, long SecondIndex) : RaftViolation
{
    /// <inheritdoc />
    public override string Description => $"One proposal was applied at index {FirstIndex} and at index {SecondIndex}.";
}

/// <summary>A voter set differs from the one before it by more than one voter.</summary>
public sealed record VoterSetJumpViolation(long Index, IReadOnlyList<int> Before, IReadOnlyList<int> After) : RaftViolation
{
    /// <inheritdoc />
    public override string Description =>
        $"The voter set at index {Index} changes more than one voter: [{string.Join(", ", Before)}] to [{string.Join(", ", After)}].";
}

/// <summary>A change of the voters was answered as committed and the log does not hold it.</summary>
public sealed record VoterChangeLostViolation(VoterChangeKind Kind, int NodeId, int Acknowledged, int Committed) : RaftViolation
{
    /// <inheritdoc />
    public override string Description =>
        $"{Acknowledged} change(s) of kind {Kind} for node {NodeId} were acknowledged and the log holds {Committed}.";
}

/// <summary>What <see cref="RaftSafetyChecker.Check"/> found.</summary>
public sealed record RaftSafetyResult(bool IsValid, IReadOnlyList<RaftViolation> Violations)
{
    /// <summary>The violations, one per line, for the message of an assertion.</summary>
    public string Describe() => string.Join(Environment.NewLine, Violations.Select(v => v.Description));
}

/// <summary>
/// Holds what a quorum was seen to do against what Raft guarantees whatever fails:
/// <list type="number">
///   <item>a term has one leader at most (election safety);</item>
///   <item>the nodes apply the same entry at an index, in rising order (state machine safety);</item>
///   <item>an entry answered as committed stays at its index (leader completeness), once;</item>
///   <item>the voters change by one voter at a time, and a change answered as committed is in the log.</item>
/// </list>
/// </summary>
/// <remarks>
/// The checker reads the record and says nothing of liveness: a quorum that made no progress breaks none of these.
/// A proposal or change that was not answered as committed may be in the log or not.
/// </remarks>
public sealed class RaftSafetyChecker
{
    /// <summary>Checks <paramref name="observations"/>.</summary>
    public RaftSafetyResult Check(RaftObservations observations)
    {
        ArgumentNullException.ThrowIfNull(observations);

        var violations = new List<RaftViolation>();
        CheckLeaders(observations, violations);
        var log = CheckApplied(observations, violations);
        CheckAcknowledged(observations, log, violations);
        CheckVoters(observations, log, violations);
        return new RaftSafetyResult(violations.Count == 0, violations);
    }

    private static void CheckLeaders(RaftObservations observations, List<RaftViolation> violations)
    {
        foreach (var term in observations.LeaderClaims.GroupBy(c => c.Term))
        {
            var leaders = term.Select(c => c.LeaderId).Distinct().Order().ToList();
            for (var i = 1; i < leaders.Count; i++)
                violations.Add(new TwoLeadersInOneTermViolation(term.Key, leaders[0], leaders[i]));
        }
    }

    // The log as the nodes applied it: the first entry seen at each index, with every other held against it.
    private static SortedDictionary<long, AppliedEntry> CheckApplied(RaftObservations observations, List<RaftViolation> violations)
    {
        var log = new SortedDictionary<long, AppliedEntry>();
        var last = new Dictionary<(int NodeId, int Incarnation), AppliedEntry>();

        foreach (var entry in observations.Applied)
        {
            if (last.TryGetValue((entry.NodeId, entry.Incarnation), out var before) && entry.Index <= before.Index)
                violations.Add(new AppliedOutOfOrderViolation(before, entry));
            last[(entry.NodeId, entry.Incarnation)] = entry;

            if (!log.TryGetValue(entry.Index, out var known))
                log[entry.Index] = entry;
            else if (!Same(known, entry))
                violations.Add(new DivergentEntryViolation(entry.Index, known, entry));
        }

        return log;
    }

    private static void CheckAcknowledged(
        RaftObservations observations, SortedDictionary<long, AppliedEntry> log, List<RaftViolation> violations)
    {
        var seen = new Dictionary<string, long>(StringComparer.Ordinal);

        foreach (var proposal in observations.Acknowledged)
        {
            if (!log.TryGetValue(proposal.Index, out var found))
                violations.Add(new AcknowledgedEntryLostViolation(proposal, null));
            else if (!found.Data.AsSpan().SequenceEqual(proposal.Data))
                violations.Add(new AcknowledgedEntryLostViolation(proposal, found));
        }

        // A proposal's bytes are its own: the same bytes at two indexes are one proposal written twice.
        var proposed = observations.Acknowledged.Select(p => Convert.ToHexString(p.Data)).ToHashSet(StringComparer.Ordinal);
        foreach (var (index, entry) in log)
        {
            var key = Convert.ToHexString(entry.Data);
            if (!proposed.Contains(key))
                continue;
            if (seen.TryGetValue(key, out var first))
                violations.Add(new AppliedTwiceViolation(first, index));
            else
                seen[key] = index;
        }
    }

    private static void CheckVoters(
        RaftObservations observations, SortedDictionary<long, AppliedEntry> log, List<RaftViolation> violations)
    {
        var committed = new Dictionary<(VoterChangeKind Kind, int NodeId), int>();
        IReadOnlyList<int> voters = observations.InitialVoters;

        foreach (var (index, entry) in log)
        {
            if (entry.CommandType != MetadataCommandType.VoterChange)
                continue;

            IReadOnlyList<int> next = [.. VoterSetEntry.Decode(entry.Data).Voters.Select(v => v.NodeId).Order()];
            var added = next.Except(voters).ToList();
            var removed = voters.Except(next).ToList();
            if (added.Count + removed.Count > 1)
                violations.Add(new VoterSetJumpViolation(index, voters, next));

            foreach (var id in added)
                committed[(VoterChangeKind.Add, id)] = committed.GetValueOrDefault((VoterChangeKind.Add, id)) + 1;
            foreach (var id in removed)
                committed[(VoterChangeKind.Remove, id)] = committed.GetValueOrDefault((VoterChangeKind.Remove, id)) + 1;
            voters = next;
        }

        // A change that was not answered may have committed all the same, so the log holds as many or more.
        foreach (var change in observations.VoterChanges.GroupBy(c => (c.Kind, c.NodeId)))
        {
            var held = committed.GetValueOrDefault(change.Key);
            if (held < change.Count())
                violations.Add(new VoterChangeLostViolation(change.Key.Kind, change.Key.NodeId, change.Count(), held));
        }
    }

    private static bool Same(AppliedEntry a, AppliedEntry b) =>
        a.Term == b.Term && a.CommandType == b.CommandType && a.Data.AsSpan().SequenceEqual(b.Data);
}
