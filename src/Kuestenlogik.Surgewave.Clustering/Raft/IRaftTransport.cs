namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Transport layer for Raft RPC communication between nodes.
/// </summary>
public interface IRaftTransport
{
    /// <summary>
    /// Get the list of peer node IDs in the cluster.
    /// </summary>
    IReadOnlyList<int> GetPeerIds();

    /// <summary>
    /// Send a PreVote RPC to a peer (Pre-Vote protocol extension).
    /// Pre-Vote prevents disruptive elections by checking if peers would vote
    /// before actually incrementing the term.
    /// </summary>
    Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct);

    /// <summary>
    /// Send a RequestVote RPC to a peer.
    /// </summary>
    Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct);

    /// <summary>
    /// Send an AppendEntries RPC to a peer.
    /// </summary>
    Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct);

    /// <summary>
    /// Send one piece of a snapshot to a peer whose next entry is not in the leader's log any more (#354).
    /// </summary>
    Task<InstallSnapshotResponse> SendInstallSnapshotAsync(int peerId, InstallSnapshotRequest request, CancellationToken ct) =>
        Task.FromException<InstallSnapshotResponse>(new NotSupportedException($"{GetType().Name} carries no snapshots."));

    /// <summary>
    /// Check if a peer is reachable (can establish a TCP connection).
    /// Used during startup to wait for peers before enabling elections.
    /// </summary>
    Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct);

    /// <summary>
    /// Told once, by the node that sends over this transport, where the voter set of its log is read (#356): it names
    /// the endpoints of the voters. A transport that reaches its peers another way leaves it.
    /// </summary>
    /// <param name="votersOfLog">Gives the newest voter set of the log; null while the log names none.</param>
    void UseVoters(Func<RaftConfiguration?> votersOfLog) { }
}

/// <summary>
/// State machine interface for applying committed log entries.
/// </summary>
public interface IRaftStateMachine
{
    /// <summary>
    /// Apply a committed log entry to the state machine.
    /// This should be idempotent - applying the same entry twice should have no effect.
    /// </summary>
    void Apply(RaftLogEntry entry);

    /// <summary>
    /// What the entries of the log up to the last of <paramref name="entries"/> say, to take their place (#354): the
    /// snapshot <paramref name="before"/> them, null where they are the first, with the entries applied.
    /// </summary>
    /// <remarks>
    /// Made of what it is given and nothing else: what this state machine holds may go beyond the log. Called while
    /// other entries are applied, on another thread.
    /// </remarks>
    /// <returns>The snapshot; null from a state machine that makes none, whose log is then kept whole.</returns>
    byte[]? Snapshot(byte[]? before, IReadOnlyList<RaftLogEntry> entries) => null;

    /// <summary>
    /// Brings the state machine to what <paramref name="snapshot"/> says, from the state that entries before its last
    /// one led to, or from none. Called in the place of <see cref="Apply"/> for the entries it covers.
    /// </summary>
    void Restore(byte[] snapshot) => throw new NotSupportedException($"{GetType().Name} takes no snapshots.");
}
