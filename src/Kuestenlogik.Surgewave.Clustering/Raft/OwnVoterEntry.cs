namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// What a node finds when it holds its own entry of the voter set against what it is (#347).
/// </summary>
public enum OwnVoterEntryState
{
    /// <summary>The voter set of the log does not name the node, or there is none: nothing to hold.</summary>
    None,

    /// <summary>The entry names the node's directory and endpoint.</summary>
    Current,

    /// <summary>The entry lacks the node's directory or names another endpoint.</summary>
    Stale,

    /// <summary>
    /// The entry names another directory. It is left as it is: the directory is what tells a voter from another
    /// node that starts under its id, and a node that could rename its entry would take the vote with it.
    /// </summary>
    OtherDirectory,
}

/// <summary>
/// Holds a node's entry of the voter set against the directory and the replication endpoint it runs with, and names
/// the update that makes the entry true (#347, KIP-853's UpdateRaftVoter, which a voter sends when its endpoints
/// have changed).
/// </summary>
/// <remarks>
/// The leader does it, with what the node says of itself (#356): the node has to be heard before it holds the log,
/// and so before it can read its own entry.
/// </remarks>
public static class OwnVoterEntry
{
    /// <summary>The name of the listener the metadata log is replicated over.</summary>
    public const string ReplicationListener = "REPLICATION";

    /// <summary>What a node says of itself to the leader: its directory and its replication endpoint.</summary>
    public static VoterChange Statement(int nodeId, Guid directoryId, string host, int replicationPort)
        => new(VoterChangeKind.Own, nodeId, directoryId, [Replication(host, replicationPort)], TimeSpan.Zero);

    private static RaftListener Replication(string host, int port)
        => new() { Name = ReplicationListener, Host = host, Port = (ushort)port };

    /// <summary>Holds the entry of <paramref name="nodeId"/> in <paramref name="voters"/> against what the node is.</summary>
    /// <param name="voters">The voter set of the node's log; null where the voters are those of the configuration.</param>
    /// <param name="nodeId">The node.</param>
    /// <param name="directoryId">The id of its log directory; the zero id where it has none.</param>
    /// <param name="host">The host the cluster replicates to it at.</param>
    /// <param name="replicationPort">The port.</param>
    /// <returns>The state, and for <see cref="OwnVoterEntryState.Stale"/> the change to make.</returns>
    public static (OwnVoterEntryState State, VoterChange? Update) Hold(
        RaftConfiguration? voters, int nodeId, Guid directoryId, string host, int replicationPort)
    {
        ArgumentNullException.ThrowIfNull(host);
        if (voters?.Voters.FirstOrDefault(v => v.NodeId == nodeId) is not { } entry)
            return (OwnVoterEntryState.None, null);

        if (entry.DirectoryId != Guid.Empty && directoryId != Guid.Empty && entry.DirectoryId != directoryId)
            return (OwnVoterEntryState.OtherDirectory, null);

        // An entry without a directory — a voter of the configuration, which the first change wrote into the log
        // as it was — gets the node's.
        var directory = entry.DirectoryId != Guid.Empty ? entry.DirectoryId : directoryId;
        var own = Replication(host, replicationPort);
        var named = entry.Listeners.FirstOrDefault(l => l.Name == ReplicationListener);
        if (entry.DirectoryId == directory && named == own)
            return (OwnVoterEntryState.Current, null);

        // The other listeners of the entry are kept: a change may have named some this broker knows nothing of.
        IReadOnlyList<RaftListener> listeners = [own, .. entry.Listeners.Where(l => l.Name != ReplicationListener)];
        return (OwnVoterEntryState.Stale, new VoterChange(VoterChangeKind.Update, nodeId, directory, listeners, TimeSpan.Zero));
    }
}
