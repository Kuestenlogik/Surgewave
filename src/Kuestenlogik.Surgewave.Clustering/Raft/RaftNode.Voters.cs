using System.Collections.Immutable;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>How a change of the metadata log's voters ended (#341).</summary>
public enum VoterChangeOutcome
{
    /// <summary>The new voter set is committed.</summary>
    Done = 0,

    /// <summary>This node does not lead the metadata log; the leader takes the change.</summary>
    NotLeader = 1,

    /// <summary>
    /// Not in time: the leader has not committed an entry of its term yet, another change is not committed yet, the
    /// node to add has not caught up, or the new voter set was not committed within the request's time. A change
    /// that was appended may still commit.
    /// </summary>
    TimedOut = 2,

    /// <summary>The node to add votes already.</summary>
    DuplicateVoter = 3,

    /// <summary>The node to remove or update does not vote.</summary>
    VoterNotFound = 4,

    /// <summary>The change cannot be made: it would leave the log without a voter.</summary>
    Invalid = 5,
}

/// <summary>What a change of the voters does.</summary>
public enum VoterChangeKind : byte
{
    /// <summary>No change: what a payload without a kind reads as, and is refused.</summary>
    None = 0,

    /// <summary>A node that follows the log gets a vote.</summary>
    Add = 1,

    /// <summary>A voter loses its vote and follows the log.</summary>
    Remove = 2,

    /// <summary>A voter's endpoints change.</summary>
    Update = 3,

    /// <summary>
    /// A node names its own directory and replication endpoint, for the case that it is a voter and its entry says
    /// something else (#356). It does not have to know its entry: the leader holds the two against each other.
    /// </summary>
    Own = 4,
}

/// <summary>
/// One change of the metadata log's voters, as it is handed from the broker that was asked to the log's leader.
/// </summary>
/// <param name="Kind">What changes.</param>
/// <param name="NodeId">The node it changes for.</param>
/// <param name="DirectoryId">The node's directory id; the zero id where it has none.</param>
/// <param name="Listeners">The node's endpoints; none for a removal.</param>
/// <param name="Timeout">How long the change may take; zero for the leader's <c>RaftVoterChangeTimeoutMs</c>.</param>
/// <param name="AwaitCommit">
/// Whether the answer waits for the new voter set to be committed, or is given once the leader has written it
/// (AddRaftVoter's <c>AckWhenCommitted</c>).
/// </param>
public sealed record VoterChange(
    VoterChangeKind Kind,
    int NodeId,
    Guid DirectoryId,
    IReadOnlyList<RaftListener> Listeners,
    TimeSpan Timeout,
    bool AwaitCommit = true);

/// <summary>The answer to a change of the voters, with the leader the node knows.</summary>
public readonly record struct VoterChangeResult(VoterChangeOutcome Outcome, string? Message, int LeaderId, int LeaderEpoch)
{
    /// <summary>Whether the new voter set is committed.</summary>
    public bool IsDone => Outcome == VoterChangeOutcome.Done;
}

/// <summary>
/// The voters of the metadata log as an entry of it (#341): Surgewave's own form until the log is in Kafka's
/// format, where it is <c>VotersRecord</c> (#339).
/// </summary>
public static class VoterSetEntry
{
    private const byte Version = 1;

    /// <summary>The entry's data for <paramref name="configuration"/>.</summary>
    public static byte[] Encode(RaftConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        using var stream = new MemoryStream();
        using (var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(Version);
            writer.Write(configuration.ConfigurationSequence);
            writer.Write(configuration.Voters.Length);
            foreach (var voter in configuration.Voters)
            {
                writer.Write(voter.NodeId);
                writer.Write(voter.DirectoryId.ToByteArray());
                writer.Write(voter.Listeners.Length);
                foreach (var listener in voter.Listeners)
                {
                    writer.Write(listener.Name);
                    writer.Write(listener.Host);
                    writer.Write(listener.Port);
                }
            }
        }

        return stream.ToArray();
    }

    /// <summary>The voters an entry's data names.</summary>
    /// <exception cref="InvalidDataException">The data is no voter set this version reads.</exception>
    public static RaftConfiguration Decode(byte[] data)
    {
        ArgumentNullException.ThrowIfNull(data);
        try
        {
            using var reader = new BinaryReader(new MemoryStream(data), Encoding.UTF8);
            var version = reader.ReadByte();
            if (version != Version)
                throw new InvalidDataException($"A voter set of version {version}; this node reads version {Version}.");

            var sequence = reader.ReadInt64();
            var count = reader.ReadInt32();
            var voters = ImmutableArray.CreateBuilder<RaftVoter>(count);
            for (var i = 0; i < count; i++)
            {
                var nodeId = reader.ReadInt32();
                var directoryId = new Guid(reader.ReadBytes(16));
                var listenerCount = reader.ReadInt32();
                var listeners = ImmutableArray.CreateBuilder<RaftListener>(listenerCount);
                for (var l = 0; l < listenerCount; l++)
                    listeners.Add(new RaftListener { Name = reader.ReadString(), Host = reader.ReadString(), Port = reader.ReadUInt16() });
                voters.Add(new RaftVoter { NodeId = nodeId, DirectoryId = directoryId, Listeners = listeners.ToImmutable() });
            }

            return new RaftConfiguration { Voters = voters.ToImmutable(), ConfigurationSequence = sequence };
        }
        catch (Exception ex) when (ex is EndOfStreamException or ArgumentException or OverflowException)
        {
            throw new InvalidDataException("The entry holds no voter set.", ex);
        }
    }
}

public sealed partial class RaftNode
{
    // One change of the voters at a time, from its checks to its commit.
    private readonly SemaphoreSlim _voterChanges = new(1, 1);

    // The voters the node was started with, which hold until the log names others.
    private IRaftVoterSet _configuredVoterSet = null!;

    // The newest voter set of the log and the index of its entry; null and 0 where the log has none.
    private RaftConfiguration? _logVoters;
    private long _voterChangeIndex;

    /// <summary>
    /// The voters of the log with their endpoints, where a change has named them; null while the voters are those
    /// of the configuration.
    /// </summary>
    public RaftConfiguration? VotersOfLog
    {
        get { lock (_lock) return _logVoters; }
    }

    /// <summary>
    /// Takes the voters from the newest voter set in the log, or from the configuration where it has none (#341).
    /// </summary>
    /// <remarks>
    /// A node uses the newest voter set in its log from the moment the entry is there, committed or not, and falls
    /// back when the entry is cut off — the single-server change of the Raft dissertation (§4.1), and what KRaft
    /// does. Called under the node's lock whenever the log has changed.
    /// </remarks>
    private void AdoptVotersOfLog()
    {
        for (var i = _log.Count - 1; i >= 0; i--)
        {
            if (TryAdopt(_log[i]))
                return;
        }

        // The entry that named them may be one a snapshot has taken the place of (#354).
        if (_snapshotVoters is { } voters)
        {
            Adopt(voters, _snapshotVotersIndex);
            return;
        }

        _logVoters = null;
        _voterChangeIndex = 0;
        _voterSet = _configuredVoterSet;
    }

    // The entry just appended: nothing to do unless it is a voter set.
    private void NoteAppended(RaftLogEntry entry)
    {
        TryAdopt(entry);
    }

    private bool TryAdopt(RaftLogEntry entry)
    {
        if (VotersOf(entry) is not { } voters)
            return false;

        Adopt(voters, entry.Index);
        return true;
    }

    // The voters an entry names; null where it is no voter set, or none that can be read.
    private RaftConfiguration? VotersOf(RaftLogEntry entry)
    {
        if (entry.CommandType != MetadataCommandType.VoterChange)
            return null;

        try
        {
            var voters = VoterSetEntry.Decode(entry.Data);
            return voters.Voters.IsEmpty ? null : voters;
        }
        catch (InvalidDataException ex)
        {
            // Left as it is found: the node goes on with the voters it had.
            LogUnreadableVoterSet(entry.Index, ex);
            return null;
        }
    }

    private void Adopt(RaftConfiguration voters, long index)
    {
        _logVoters = voters;
        _voterChangeIndex = index;
        _voterSet = new ConfiguredVoterSet(voters.Voters.Select(v => v.NodeId));
        LogVotersAdopted(index, string.Join(", ", _voterSet.VoterIds));
    }

    /// <summary>Makes <paramref name="change"/> where this node leads the log (#341).</summary>
    public Task<VoterChangeResult> ChangeVoterAsync(VoterChange change, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(change);
        return change.Kind switch
        {
            VoterChangeKind.Add => AddVoterAsync(change.NodeId, change.DirectoryId, change.Listeners, change.Timeout, ct, change.AwaitCommit),
            VoterChangeKind.Remove => RemoveVoterAsync(change.NodeId, change.Timeout, ct, change.DirectoryId),
            VoterChangeKind.Update => UpdateVoterAsync(change.NodeId, change.DirectoryId, change.Listeners, change.Timeout, ct),
            VoterChangeKind.Own => KeepVoterAsync(change.NodeId, change.DirectoryId, change.Listeners, change.Timeout, ct),
            _ => Task.FromResult(Refused(VoterChangeOutcome.Invalid, $"A change of kind {(byte)change.Kind} is not known.")),
        };
    }

    /// <summary>
    /// Adds <paramref name="nodeId"/> to the voters (#341, KIP-853's AddRaftVoter). The node follows the log as an
    /// observer; it is added once it holds all the leader has, and the answer is given when the new voter set is
    /// committed.
    /// </summary>
    /// <param name="nodeId">The node to add.</param>
    /// <param name="directoryId">Its directory id.</param>
    /// <param name="listeners">Its endpoints.</param>
    /// <param name="timeout">How long the change may take.</param>
    /// <param name="ct">Cancels the wait.</param>
    /// <param name="awaitCommit">False to answer once the leader has written the new voter set.</param>
    public Task<VoterChangeResult> AddVoterAsync(
        int nodeId, Guid directoryId, IReadOnlyList<RaftListener> listeners, TimeSpan timeout, CancellationToken ct,
        bool awaitCommit = true)
    {
        ArgumentNullException.ThrowIfNull(listeners);
        return ChangeVotersAsync(
            current => current.ContainsVoter(nodeId)
                ? (null, Refused(VoterChangeOutcome.DuplicateVoter, $"Node {nodeId} is a voter already."))
                : (current.AddVoter(new RaftVoter { NodeId = nodeId, DirectoryId = directoryId, Listeners = [.. listeners] }), default),
            catchUp: nodeId, timeout, ct, awaitCommit);
    }

    /// <summary>
    /// Removes <paramref name="nodeId"/> from the voters (#341, RemoveRaftVoter). A leader that removes itself
    /// commits the new voter set without counting itself and then steps down.
    /// </summary>
    /// <param name="nodeId">The voter to remove.</param>
    /// <param name="timeout">How long the change may take.</param>
    /// <param name="ct">Cancels the wait.</param>
    /// <param name="directoryId">
    /// The voter's directory id, which Kafka's RemoveRaftVoter names with the node: where both it and the voter's
    /// are known and differ, the voter meant is not this one. The zero id says nothing.
    /// </param>
    public Task<VoterChangeResult> RemoveVoterAsync(int nodeId, TimeSpan timeout, CancellationToken ct, Guid directoryId = default)
    {
        return ChangeVotersAsync(
            current => current.Voters.FirstOrDefault(v => v.NodeId == nodeId) is not { } voter
                    || (directoryId != Guid.Empty && voter.DirectoryId != Guid.Empty && voter.DirectoryId != directoryId)
                ? (null, Refused(VoterChangeOutcome.VoterNotFound, $"Node {nodeId} with directory {directoryId} is no voter."))
                : current.Voters.Length == 1
                    ? (null, Refused(VoterChangeOutcome.Invalid, $"Node {nodeId} is the last voter."))
                    : (current.RemoveVoter(nodeId), default),
            catchUp: null, timeout, ct);
    }

    /// <summary>
    /// Changes the endpoints of the voter <paramref name="nodeId"/> (#341, UpdateRaftVoter).
    /// </summary>
    /// <remarks>
    /// The directory is what the voter is known by, as for a removal (#347): an update that names another than the
    /// voter's is for a node that does not vote, and is refused — it replaced the voter's directory, so any node
    /// that started under the id could take the vote. An update gives a voter without a directory the one it names,
    /// and one that names none leaves the voter's.
    /// </remarks>
    public Task<VoterChangeResult> UpdateVoterAsync(
        int nodeId, Guid directoryId, IReadOnlyList<RaftListener> listeners, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(listeners);
        return ChangeVotersAsync(
            current => current.Voters.FirstOrDefault(v => v.NodeId == nodeId) is not { } voter
                ? (null, Refused(VoterChangeOutcome.VoterNotFound, $"Node {nodeId} is no voter."))
                : directoryId != Guid.Empty && voter.DirectoryId != Guid.Empty && voter.DirectoryId != directoryId
                    ? (null, Refused(VoterChangeOutcome.VoterNotFound, $"Node {nodeId} with directory {directoryId} is no voter."))
                    : (current.UpdateVoter(new RaftVoter
                    {
                        NodeId = nodeId,
                        DirectoryId = directoryId != Guid.Empty ? directoryId : voter.DirectoryId,
                        Listeners = [.. listeners],
                    }), default),
            catchUp: null, timeout, ct);
    }

    /// <summary>
    /// Makes the entry of <paramref name="nodeId"/> in the voter set say what the node says of itself (#356). Nothing
    /// is written where the entry says it already, where the node does not vote, and where the log names no voters.
    /// </summary>
    /// <returns>
    /// <see cref="VoterChangeOutcome.Done"/> with a message where there was nothing to write;
    /// <see cref="VoterChangeOutcome.VoterNotFound"/> where the voter has another directory.
    /// </returns>
    public Task<VoterChangeResult> KeepVoterAsync(
        int nodeId, Guid directoryId, IReadOnlyList<RaftListener> listeners, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(listeners);
        if (listeners.FirstOrDefault(l => l.Name == OwnVoterEntry.ReplicationListener) is not { } own)
            return Task.FromResult(Refused(VoterChangeOutcome.Invalid, $"Node {nodeId} named no replication endpoint."));

        return ChangeVotersAsync(
            current =>
            {
                // The voters of the configuration stay those of the configuration: an entry for one of them would
                // make a voter set of the log out of a list every node reads for itself.
                var (state, update) = OwnVoterEntry.Hold(_logVoters, nodeId, directoryId, own.Host, own.Port);
                return state switch
                {
                    OwnVoterEntryState.None => (null, NothingToChange($"The voter set of the log does not name node {nodeId}.")),
                    OwnVoterEntryState.Current => (null, NothingToChange($"The entry of node {nodeId} is as it says.")),
                    OwnVoterEntryState.OtherDirectory =>
                        (null, Refused(VoterChangeOutcome.VoterNotFound, $"Node {nodeId} with directory {directoryId} is no voter.")),
                    _ => (current.UpdateVoter(new RaftVoter
                    {
                        NodeId = nodeId,
                        DirectoryId = update!.DirectoryId,
                        Listeners = [.. update.Listeners],
                    }), default),
                };
            },
            catchUp: null, timeout, ct);
    }

    private VoterChangeResult NothingToChange(string message)
        => new(VoterChangeOutcome.Done, message, _leaderId ?? -1, _currentTerm);

    private async Task<VoterChangeResult> ChangeVotersAsync(
        Func<RaftConfiguration, (RaftConfiguration? Changed, VoterChangeResult Refusal)> change,
        int? catchUp,
        TimeSpan timeout,
        CancellationToken ct,
        bool awaitCommit = true)
    {
        // A request that names no time gets the configured one.
        if (timeout <= TimeSpan.Zero)
            timeout = TimeSpan.FromMilliseconds(_config.RaftVoterChangeTimeoutMs);

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(timeout);

        try
        {
            await _voterChanges.WaitAsync(bounded.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return Refused(VoterChangeOutcome.TimedOut, "Another change of the voters did not end in time.");
        }

        try
        {
            RaftConfiguration changed;
            long caughtUpAt;
            lock (_lock)
            {
                if (Check(change, out changed!) is { } refusal)
                    return refusal;
                caughtUpAt = LastLogIndex;
            }

            // The node to add holds all this leader had: a voter that is far behind would count towards the
            // majority and hold up every commit until it has caught up.
            if (catchUp is { } joining)
            {
                if (!_transport.GetPeerIds().Contains(joining))
                    return Refused(VoterChangeOutcome.TimedOut, $"Node {joining} is not known to the leader: it does not follow the log.");

                try
                {
                    await _replicated.GetOrAdd(joining, static _ => new IndexWatermark())
                        .WaitAsync(caughtUpAt, bounded.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    return Refused(VoterChangeOutcome.TimedOut, $"Node {joining} did not catch up with the leader in time.");
                }

                // Asked again: the wait let the lock go, and the leadership may have gone with it.
                lock (_lock)
                {
                    if (Check(change, out changed!) is { } refusal)
                        return refusal;
                }
            }

            var data = VoterSetEntry.Encode(changed);
            var index = await ProposeAsync(MetadataCommandType.VoterChange, data, ct).ConfigureAwait(false);
            if (index < 0)
                return Refused(VoterChangeOutcome.NotLeader, "This node does not lead the metadata log.");

            if (!awaitCommit)
                return new VoterChangeResult(VoterChangeOutcome.Done, null, LeaderId ?? -1, CurrentTerm);

            bool committed;
            try
            {
                committed = await WaitForCommitOfAsync(index, data, timeout, bounded.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                committed = false;
            }

            return committed
                ? new VoterChangeResult(VoterChangeOutcome.Done, null, LeaderId ?? -1, CurrentTerm)
                : Refused(VoterChangeOutcome.TimedOut, "The new voter set was not committed in time; it may still be.");
        }
        finally
        {
            _voterChanges.Release();
        }
    }

    // Under the lock: what stands against a change now, null where nothing does, with the voter set it leads to.
    private VoterChangeResult? Check(
        Func<RaftConfiguration, (RaftConfiguration? Changed, VoterChangeResult Refusal)> change, out RaftConfiguration? changed)
    {
        changed = null;
        if (_state != RaftState.Leader)
            return Refused(VoterChangeOutcome.NotLeader, "This node does not lead the metadata log.");

        // A leader may hold a voter set of an earlier term that it cannot know to be committed: only once an entry
        // of its own term is committed does it know what the voters before the change are (the correction to §4.1
        // of the Raft dissertation).
        if (TermAt(_commitIndex) != _currentTerm)
            return Refused(VoterChangeOutcome.TimedOut, "The leader has not committed an entry of its term yet.");

        // One change at a time: two changes that overlap could each have a majority the other does not share.
        if (_voterChangeIndex > _commitIndex)
            return Refused(VoterChangeOutcome.TimedOut, "The last change of the voters is not committed yet.");

        var current = _logVoters ?? new RaftConfiguration
        {
            Voters = [.. _voterSet.VoterIds.Select(id => new RaftVoter { NodeId = id, DirectoryId = Guid.Empty, Listeners = [] })],
            ConfigurationSequence = 0,
        };

        var (next, refusal) = change(current);
        if (next is null)
            return refusal;

        changed = next;
        return null;
    }

    private VoterChangeResult Refused(VoterChangeOutcome outcome, string message)
        => new(outcome, message, _leaderId ?? -1, _currentTerm);

    [LoggerMessage(Level = LogLevel.Information, Message = "The voters of the metadata log are {Voters}, by the entry at index {Index}")]
    private partial void LogVotersAdopted(long index, string voters);

    [LoggerMessage(Level = LogLevel.Error, Message = "The voter set at index {Index} cannot be read; the voters stay as they are")]
    private partial void LogUnreadableVoterSet(long index, Exception ex);
}
