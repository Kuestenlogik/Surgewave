namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Raft RPC: InstallSnapshot request from the leader (§7 of the Raft paper, #354). It carries one piece of a snapshot to a
/// node whose next entry the leader's log does not hold any more.
/// </summary>
/// <param name="Term">The leader's term.</param>
/// <param name="LeaderId">The leader.</param>
/// <param name="LastIndex">The index of the last entry the snapshot covers.</param>
/// <param name="LastTerm">That entry's term.</param>
/// <param name="VotersIndex">The index of the entry that named <paramref name="Voters"/>; 0 without one.</param>
/// <param name="Voters">The voter set in the snapshot, null where the log named none.</param>
/// <param name="TotalLength">How long the snapshot's data is in all.</param>
/// <param name="Position">Where in the data this piece belongs.</param>
/// <param name="Data">The piece.</param>
public sealed record InstallSnapshotRequest(
    int Term,
    int LeaderId,
    long LastIndex,
    int LastTerm,
    long VotersIndex,
    RaftConfiguration? Voters,
    int TotalLength,
    int Position,
    ReadOnlyMemory<byte> Data);

/// <summary>
/// Raft RPC: InstallSnapshot response.
/// </summary>
/// <param name="Term">The term the node is in.</param>
/// <param name="Received">
/// How much of the snapshot the node has, from its start. All of it, where the snapshot is on the node's disk and in its
/// log's place.
/// </param>
public sealed record InstallSnapshotResponse(int Term, int Received);
