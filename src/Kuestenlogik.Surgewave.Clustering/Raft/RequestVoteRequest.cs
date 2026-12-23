namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Raft RPC: RequestVote request from candidate.
/// </summary>
/// <param name="Term">The term the candidate stands for.</param>
/// <param name="CandidateId">The node that asks for the vote.</param>
/// <param name="LastLogIndex">The index of the last entry the candidate holds.</param>
/// <param name="LastLogTerm">The term of the last entry the candidate holds.</param>
/// <param name="ClusterId">The candidate's cluster id, null where it has none yet; a voter of another cluster refuses.</param>
public sealed record RequestVoteRequest(
    int Term,
    int CandidateId,
    long LastLogIndex,
    int LastLogTerm,
    string? ClusterId = null
);
