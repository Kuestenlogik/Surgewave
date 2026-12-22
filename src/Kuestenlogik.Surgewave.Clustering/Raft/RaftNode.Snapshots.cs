using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

// Snapshots of the metadata log (#354). The log grew for as long as the cluster lived, in memory and on disk, and a node
// that started read all of it. Every RaftSnapshotEntries entries a node now writes down what the log up to there says and
// drops the entries it no longer needs, all but the last RaftSnapshotRetainedEntries, which spare a node that is a little
// behind the whole snapshot. Every node does so for itself; a leader sends its own to a node that needs entries it has
// dropped.
//
// The snapshot is made of the snapshot before it and the entries since, not of the metadata this node goes by: that holds
// what the node knows from elsewhere too — an in-sync replica its leader has just let in and the log has not — and a
// node that started from it would hold for decided what is not.
public sealed partial class RaftNode
{
    // What goes in one request; a snapshot of a large cluster takes several, and each shows the node a living leader.
    private const int SnapshotPieceBytes = 1024 * 1024;

    // Under _lock. The last entry that is not in _log any more, and its term.
    private long _logBase;
    private int _logBaseTerm;

    // Under _lock. The newest snapshot on disk: the last entry it covers, its term, and the voters it names. Never behind
    // _logBase, and never ahead of _commitIndex.
    private long _snapshotIndex;
    private int _snapshotTerm;
    private RaftConfiguration? _snapshotVoters;
    private long _snapshotVotersIndex;

    // Under _lock. The snapshot the state machine has yet to be given: that of the start, or one a leader sent.
    private RaftSnapshot? _restore;

    // The snapshot a leader is sending, as far as it has come. Under _lock.
    private (int Term, long LastIndex, int LastTerm, byte[] Data, int Received)? _incoming;

    // 1 while a snapshot is made. Set for good where the state machine makes none.
    private int _snapshotting;

    /// <summary>The last entry the newest snapshot of the metadata log covers; 0 while this node has none.</summary>
    public long SnapshotIndex
    {
        get { lock (_lock) return _snapshotIndex; }
    }

    /// <summary>The first entry this node's metadata log still holds.</summary>
    public long LogStartIndex
    {
        get { lock (_lock) return _logBase + 1; }
    }

    // Under _lock. The term of the entry at the index; null where the log does not reach there or does not any more.
    private int? TermAt(long index) => index == _logBase ? _logBaseTerm : GetLogEntry(index)?.Term;

    /// <summary>
    /// Under the lock, with the log as it was read: takes the snapshot for the entries it covers. True where the log on
    /// disk is not the snapshot's and starts anew behind it.
    /// </summary>
    private bool StartFromSnapshot(RaftSnapshot? snapshot, (long Index, int Term) logBase)
    {
        if (logBase.Index > (snapshot?.LastIndex ?? 0))
        {
            throw new InvalidDataException(
                $"The metadata log starts behind the entry {logBase.Index}, and there is no snapshot that reaches there. What " +
                "the entries before it said is not known, and the node does not start without it.");
        }

        (_logBase, _logBaseTerm) = logBase;
        if (snapshot is null)
            return false;

        TakeForNewest(snapshot);
        _commitIndex = snapshot.LastIndex;
        _restore = snapshot;

        // A snapshot a leader sent is written before the log is cut; the node may have stopped in between.
        if (TermAt(snapshot.LastIndex) == snapshot.LastTerm)
            return false;

        StartLogBehind(snapshot);
        return true;
    }

    // Under _lock.
    private void TakeForNewest(RaftSnapshot snapshot)
    {
        _snapshotIndex = snapshot.LastIndex;
        _snapshotTerm = snapshot.LastTerm;
        _snapshotVoters = snapshot.Voters;
        _snapshotVotersIndex = snapshot.VotersIndex;
    }

    // Under _lock. None of the entries is the snapshot's: they go, and the log goes on behind it.
    private void StartLogBehind(RaftSnapshot snapshot)
    {
        NoteCutOff(0);
        _log.Clear();
        _logBase = snapshot.LastIndex;
        _logBaseTerm = snapshot.LastTerm;
        _persistedIndex = snapshot.LastIndex;
        _ = _persistence.StartLogBehindAsync(snapshot.LastIndex, snapshot.LastTerm);
    }

    // Under _lock, with the snapshot on disk. Drops the entries it covers, up to those that are kept for a node that is
    // a little behind, and none that is not on disk yet.
    private void DropCoveredEntries()
    {
        var upTo = Math.Min(_snapshotIndex - _config.RaftSnapshotRetainedEntries, _persistedIndex);
        if (upTo <= _logBase || TermAt(upTo) is not { } term)
            return;

        _log.RemoveRange(0, (int)(upTo - _logBase));
        _logBase = upTo;
        _logBaseTerm = term;
        _ = _persistence.DropLogUpToAsync(upTo, term);
    }

    // Under _applyLock and not under _lock. Gives the state machine the snapshot that waits for it; false for none.
    private bool RestoreSnapshot()
    {
        RaftSnapshot? snapshot;
        lock (_lock)
        {
            snapshot = _restore;
        }

        if (snapshot is null)
            return false;

        _stateMachine.Restore(snapshot.Data);

        lock (_lock)
        {
            _lastApplied = snapshot.LastIndex;
            _applied.Advance(snapshot.LastIndex);
            if (ReferenceEquals(_restore, snapshot))
                _restore = null;
        }

        LogSnapshotRestored(NodeId, snapshot.LastIndex, snapshot.LastTerm);
        return true;
    }

    /// <summary>
    /// Notes that this node has caught up where the leader's commit index says so and no entry of the leader's term is
    /// left to apply: the snapshot the node started from may reach that far.
    /// </summary>
    private void NoteCaughtUpByLeader(int term, long leaderCommit)
    {
        lock (_lock)
        {
            if (!_reachedCurrentTerm && term == _currentTerm && leaderCommit <= _lastApplied && TermAt(leaderCommit) == term)
                _reachedCurrentTerm = true;
        }
    }

    // After entries were applied. A disposed node starts none, and its disposal waits for the one under way.
    private void SnapshotWhereDue()
    {
        lock (_lock)
        {
            if (!IsSnapshotDue())
                return;
        }

        if (Interlocked.Exchange(ref _snapshotting, 1) != 0)
            return;

        _ = Task.Run(async () =>
        {
            var again = true;
            var taken = false;
            if (_writes.TryEnter())
            {
                try
                {
                    again = taken = await TakeSnapshotAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // The log keeps its entries, and the next one that is applied has it tried again.
                    LogSnapshotFailed(NodeId, ex);
                }
                finally
                {
                    _writes.Exit();
                }
            }

            if (again)
                Volatile.Write(ref _snapshotting, 0);

            // What was applied meanwhile found this one under way, and may be enough for the next.
            if (taken)
                SnapshotWhereDue();
        });
    }

    // Under _lock.
    private bool IsSnapshotDue() =>
        _config.RaftSnapshotEntries > 0 && _restore is null && _lastApplied - _snapshotIndex >= _config.RaftSnapshotEntries;

    // False where the state machine makes no snapshots.
    private async Task<bool> TakeSnapshotAsync()
    {
        var started = Stopwatch.GetTimestamp();
        long beforeIndex;
        int beforeTerm;
        long upTo;
        int term;
        RaftLogEntry[] entries;
        RaftConfiguration? voters;
        long votersIndex;

        lock (_lock)
        {
            if (!IsSnapshotDue())
                return true;

            (beforeIndex, beforeTerm) = (_snapshotIndex, _snapshotTerm);
            upTo = _lastApplied;
            entries = [.. _log.GetRange((int)(beforeIndex - _logBase), (int)(upTo - beforeIndex))];
            term = entries[^1].Term;

            // The voters by the entries it covers, not those in force: a change behind them may still be cut off.
            (voters, votersIndex) = (_snapshotVoters, _snapshotVotersIndex);
            for (var i = entries.Length - 1; i >= 0; i--)
            {
                if (VotersOf(entries[i]) is not { } named)
                    continue;
                (voters, votersIndex) = (named, entries[i].Index);
                break;
            }
        }

        byte[]? before = null;
        if (beforeIndex > 0)
        {
            before = (await _persistence.LoadSnapshotAsync(beforeIndex, beforeTerm, CancellationToken.None).ConfigureAwait(false))?.Data
                ?? throw new InvalidDataException($"The snapshot up to index {beforeIndex} is not on disk any more.");
        }

        if (_stateMachine.Snapshot(before, entries) is not { } data)
            return false;

        var snapshot = new RaftSnapshot(upTo, term, data, voters, votersIndex);
        await _persistence.SaveSnapshotAsync(snapshot, CancellationToken.None).ConfigureAwait(false);

        lock (_lock)
        {
            // A leader's may have come in meanwhile, and covers more.
            if (_snapshotIndex < upTo)
                TakeForNewest(snapshot);
            DropCoveredEntries();
        }

        // The one before stays: a leader may be reading it to send it.
        _persistence.CleanupOldSnapshots(keepCount: 2);
        LogSnapshotTaken(NodeId, upTo, term, data.Length, MillisecondsSince(started));
        return true;
    }

    // Whether the log does not hold the entry the peer needs next any more.
    private bool NeedsSnapshot(int peerId)
    {
        lock (_lock)
        {
            return _state == RaftState.Leader && _nextIndex.TryGetValue(peerId, out var nextIndex) && nextIndex <= _logBase;
        }
    }

    private async Task SendSnapshotAsync(int peerId, CancellationToken ct)
    {
        int term;
        long index;
        int indexTerm;
        lock (_lock)
        {
            if (_state != RaftState.Leader)
                return;
            term = _currentTerm;
            (index, indexTerm) = (_snapshotIndex, _snapshotTerm);
        }

        // Replaced by a newer one while it was asked for: the next round sends that.
        if (await _persistence.LoadSnapshotAsync(index, indexTerm, ct).ConfigureAwait(false) is not { } snapshot)
            return;

        LogSendingSnapshot(NodeId, peerId, snapshot.LastIndex, snapshot.Data.Length);

        var position = 0;
        do
        {
            var piece = snapshot.Data.AsMemory(position, Math.Min(SnapshotPieceBytes, snapshot.Data.Length - position));
            var sentAt = DateTimeOffset.UtcNow;
            var response = await _transport.SendInstallSnapshotAsync(
                peerId,
                new InstallSnapshotRequest(
                    term, NodeId, snapshot.LastIndex, snapshot.LastTerm, snapshot.VotersIndex, snapshot.Voters,
                    snapshot.Data.Length, position, piece),
                ct).ConfigureAwait(false);

            _lastPeerContact[peerId] = DateTimeOffset.UtcNow;
            position += piece.Length;

            var deposed = false;
            lock (_lock)
            {
                if (response.Term > _currentTerm)
                {
                    BecomeFollower(response.Term);
                    RestartElectionTimer();
                    deposed = true;
                }
                else if (_state != RaftState.Leader || _currentTerm != term)
                {
                    return;
                }
                else if (response.Received != position)
                {
                    // It has lost what came before, as a node that was started again has. The next round starts over.
                    return;
                }
                else if (position == snapshot.Data.Length)
                {
                    _nextIndex[peerId] = snapshot.LastIndex + 1;
                    _matchIndex[peerId] = snapshot.LastIndex;
                    _peerAnswered[peerId] = sentAt;
                    _replicated.GetOrAdd(peerId, static _ => new IndexWatermark()).Advance(snapshot.LastIndex);
                }
            }

            if (deposed)
            {
                AnnounceLeadership();
                return;
            }
        }
        while (position < snapshot.Data.Length);
    }

    /// <summary>
    /// Handle InstallSnapshot RPC from the leader: one piece of a snapshot that takes the place of this node's log up to
    /// the entry it covers (#354).
    /// </summary>
    /// <remarks>
    /// Answered with all of it once the snapshot is on disk and the log starts behind it; the state machine is given it
    /// after that. The leader sends the entries behind it as it does to any other node.
    /// </remarks>
    public async Task<InstallSnapshotResponse> HandleInstallSnapshotAsync(InstallSnapshotRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        await LoadAsync(ct).ConfigureAwait(false);
        NotePeerHeard(request.LeaderId);

        // As for AppendEntries: a disposed node could not write it, and does not answer.
        ObjectDisposedException.ThrowIf(!_writes.TryEnter(), this);

        var arrived = NoteAppendArrived();
        var accepted = false;
        try
        {
            var response = await TakeSnapshotOfLeaderAsync(request, ct).ConfigureAwait(false);
            accepted = response.Term == request.Term;
            return response;
        }
        finally
        {
            NoteAppendAnswered(arrived, accepted, new AppendTiming());
            _writes.Exit();
        }
    }

    private async Task<InstallSnapshotResponse> TakeSnapshotOfLeaderAsync(InstallSnapshotRequest request, CancellationToken ct)
    {
        bool stateChanged;
        int termToSave;
        int? votedForToSave;
        int received;
        RaftSnapshot? snapshot = null;

        lock (_lock)
        {
            if (request.Term < _currentTerm)
                return new InstallSnapshotResponse(_currentTerm, 0);

            stateChanged = HearFromLeader(request.Term, request.LeaderId);
            (termToSave, votedForToSave) = (_currentTerm, _votedFor);
            received = TakePiece(request);

            // One this node has caught up with meanwhile says nothing new.
            if (received == request.TotalLength)
            {
                if (request.LastIndex > _commitIndex)
                    snapshot = new RaftSnapshot(request.LastIndex, request.LastTerm, _incoming!.Value.Data, request.Voters, request.VotersIndex);
                _incoming = null;
            }
        }

        AnnounceLeadership();
        if (stateChanged)
            await _persistence.SaveStateAsync(termToSave, votedForToSave, ct).ConfigureAwait(false);

        if (snapshot is not null)
            await InstallAsync(snapshot).ConfigureAwait(false);

        return new InstallSnapshotResponse(termToSave, received);
    }

    // Under _lock. Puts the piece behind those before it and says how much there is; nothing, where they are missing.
    private int TakePiece(InstallSnapshotRequest request)
    {
        if (request.Position == 0)
            _incoming = (request.Term, request.LastIndex, request.LastTerm, new byte[request.TotalLength], 0);

        if (_incoming is not { } incoming
            || (incoming.Term, incoming.LastIndex, incoming.LastTerm) != (request.Term, request.LastIndex, request.LastTerm)
            || incoming.Data.Length != request.TotalLength
            || incoming.Received != request.Position
            || request.Data.Length > request.TotalLength - request.Position)
        {
            return 0;
        }

        request.Data.Span.CopyTo(incoming.Data.AsSpan(request.Position));
        incoming.Received += request.Data.Length;
        _incoming = incoming;
        return incoming.Received;
    }

    private async Task InstallAsync(RaftSnapshot snapshot)
    {
        // On disk before the entries it takes the place of go.
        await _persistence.SaveSnapshotAsync(snapshot, CancellationToken.None).ConfigureAwait(false);

        Task logWritten;
        lock (_lock)
        {
            // What it covers is committed, whatever the term is by now; so is what this node has committed meanwhile.
            if (snapshot.LastIndex <= _commitIndex)
                return;

            TakeForNewest(snapshot);
            _commitIndex = snapshot.LastIndex;
            _restore = snapshot;

            // A log that holds the snapshot's last entry holds the leader's entries up to it, and may go on behind it.
            if (TermAt(snapshot.LastIndex) == snapshot.LastTerm)
                DropCoveredEntries();
            else
                StartLogBehind(snapshot);

            AdoptVotersOfLog();
            logWritten = _persistence.LogWritten;
        }

        await logWritten.ConfigureAwait(false);
        LogSnapshotInstalled(NodeId, snapshot.LastIndex, snapshot.LastTerm, snapshot.Data.Length);
        ApplyInTheBackground();
        _persistence.CleanupOldSnapshots(keepCount: 2);
    }

    /// <summary>
    /// Under the lock, for a request of a leader whose term is not behind this node's: this node follows it from here.
    /// True where that changed its term or its state.
    /// </summary>
    private bool HearFromLeader(int term, int leaderId)
    {
        // Reset election timeout (we heard from the leader)
        _lastHeartbeat = DateTimeOffset.UtcNow;
        _leaderContact = Stopwatch.GetTimestamp();
        RestartElectionTimer();

        var stateChanged = false;

        // Another leader of this very term: election safety is broken, which Raft rules out. Said loudly, then
        // this node follows — staying leader while naming the other one as leader was the state of #213.
        if (_state == RaftState.Leader && term == _currentTerm && leaderId != NodeId)
        {
            LogElectionSafetyViolation(_currentTerm, leaderId);
            BecomeFollower(term);
            stateChanged = true;
        }

        // If we see a newer term or we're candidate, become follower
        if (term > _currentTerm || _state == RaftState.Candidate)
        {
            BecomeFollower(term);
            stateChanged = true;
        }

        _leaderId = leaderId;
        return stateChanged;
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "[node {NodeId}] The metadata starts from the snapshot up to index {LastIndex} of term {LastTerm}")]
    private partial void LogSnapshotRestored(int nodeId, long lastIndex, int lastTerm);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "[node {NodeId}] Took a snapshot of the metadata log up to index {LastIndex} of term {LastTerm}: {Bytes} bytes in {TookMs} ms")]
    private partial void LogSnapshotTaken(int nodeId, long lastIndex, int lastTerm, int bytes, long tookMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "[node {NodeId}] No snapshot of the metadata log could be taken; the log keeps its entries")]
    private partial void LogSnapshotFailed(int nodeId, Exception ex);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "[node {NodeId}] Sends node {PeerId}, which needs entries that are not in the log any more, the snapshot up to index {LastIndex}: {Bytes} bytes")]
    private partial void LogSendingSnapshot(int nodeId, int peerId, long lastIndex, int bytes);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "[node {NodeId}] Took the leader's snapshot up to index {LastIndex} of term {LastTerm} for its log: {Bytes} bytes")]
    private partial void LogSnapshotInstalled(int nodeId, long lastIndex, int lastTerm, int bytes);
}
