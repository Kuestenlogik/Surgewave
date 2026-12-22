namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Raft RPC: AppendEntries response.
/// </summary>
/// <param name="Term">The term the node is in.</param>
/// <param name="Success">Whether the node's log had the entry the request follows on, and took the request's.</param>
/// <param name="MatchIndex">
/// Up to where the node's log is the leader's. Where it is not a success, a hint for the leader where to go on from
/// (see <see cref="MayMatchUpTo"/>); 0 for none, which is what a node of a version before the hint answers.
/// </param>
public sealed record AppendEntriesResponse(
    int Term,
    bool Success,
    long MatchIndex
)
{
    // The hint "nothing matches", as 0 is "no hint".
    private const long NothingMatches = -1;

    /// <summary>
    /// The answer of a node that does not have the entry the request follows on, but may match the leader's log up to
    /// <paramref name="mayMatchUpTo"/>.
    /// </summary>
    public static AppendEntriesResponse Mismatch(int term, long mayMatchUpTo) =>
        new(term, false, mayMatchUpTo > 0 ? mayMatchUpTo : NothingMatches);

    /// <summary>
    /// The last index the leader need try next, after an answer that was no success: the entries behind it are not the
    /// leader's. Null when the node did not say.
    /// </summary>
    public long? MayMatchUpTo => Success || MatchIndex == 0 ? null : Math.Max(0, MatchIndex);
}
