namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Raft RPC: RequestVote request from candidate.
/// </summary>
/// <param name="ClusterId">The candidate's cluster id, null where it has none yet; a voter of another cluster refuses.</param>
public sealed record RequestVoteRequest(
    int Term,
    int CandidateId,
    long LastLogIndex,
    int LastLogTerm,
    string? ClusterId = null
);
