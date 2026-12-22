using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

// A follower that is at work on a request of its leader has heard from its leader (#350). The election timer used to
// be restarted when a request arrived and ran while the node applied the entries and wrote them to its disk; the
// leader sends a peer one request at a time, so for as long as that took it sent the node nothing new. Where it took
// longer than the election timeout the node campaigned against a leader that was up and sending on time, and a
// second follower at work on the same entries had not heard from the leader "recently" and gave it its pre-vote.
// So the timer runs from the answer, not from the arrival, and a node at work on a request gives no pre-vote.
//
// What an election was held for is said in numbers where a node campaigns, and a leader says when it is late.
public sealed partial class RaftNode
{
    // The Stopwatch timestamp at which the last request of a leader arrived, 0 for none; how long this node took
    // to answer the last one that it has answered; and how many it is at work on.
    private long _leaderHeardAt;
    private long _lastAppendTookMs = -1;
    private int _appendsUnderWay;

    private static long MillisecondsSince(long timestamp) =>
        (long)Stopwatch.GetElapsedTime(timestamp).TotalMilliseconds;

    private long NoteAppendArrived()
    {
        var arrived = Stopwatch.GetTimestamp();
        Volatile.Write(ref _leaderHeardAt, arrived);
        Interlocked.Increment(ref _appendsUnderWay);
        return arrived;
    }

    // accepted: the request was of this node's term, so its sender is the leader this node follows.
    private void NoteAppendAnswered(long arrived, bool accepted, AppendTiming timing)
    {
        var took = MillisecondsSince(arrived);
        Volatile.Write(ref _lastAppendTookMs, took);

        lock (_lock)
        {
            Interlocked.Decrement(ref _appendsUnderWay);

            // The silence of the leader starts here: until now it was waiting for this node.
            if (accepted && _state == RaftState.Follower)
            {
                _lastHeartbeat = DateTimeOffset.UtcNow;
                RestartElectionTimer();
            }

            // The election loop sleeps without an end while a request is under way, and looks again now.
            if (_electionSleepsUntil == long.MaxValue)
                WakeElectionLoop();
        }

        // Longer than the shortest election timeout: for that long the leader sent this node nothing new, since it
        // sends a peer one request at a time.
        if (took >= _config.RaftElectionTimeoutMinMs)
        {
            LogAppendTookLong(NodeId, took, _config.RaftElectionTimeoutMinMs);
            if (timing.StateSaved != 0)
            {
                LogAppendTimes(
                    NodeId, timing.Entries, timing.Applied,
                    Between(arrived, timing.Locked), Between(timing.Locked, timing.Unlocked), Between(timing.Unlocked, timing.AppliedAt),
                    Between(timing.AppliedAt, timing.Announced), Between(timing.Announced, timing.StateSaved),
                    MillisecondsSince(timing.StateSaved));
            }
        }
    }

    private static long Between(long from, long to) => (long)Stopwatch.GetElapsedTime(from, to).TotalMilliseconds;

    // Where the time of one request of the leader went (#357), in Stopwatch timestamps.
    private sealed class AppendTiming
    {
        public int Entries;
        public long Applied;
        public long Locked;
        public long Unlocked;
        public long AppliedAt;
        public long Announced;
        public long StateSaved;
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "[node {NodeId}] of that request ({Entries} entries, {Applied} applied): {LockWaitMs} ms until the node's lock, "
            + "{LockedMs} ms under it, {ApplyingMs} ms applying, {AnnounceMs} ms telling the listeners, {StateMs} ms saving the term, "
            + "{WriteMs} ms until the log was on disk")]
    private partial void LogAppendTimes(
        int nodeId, int entries, long applied, long lockWaitMs, long lockedMs, long applyingMs, long announceMs, long stateMs, long writeMs);

    // Under _lock. At work on a request of a leader: no time to campaign, and none to help another node campaign.
    private bool IsAtWorkForLeader => _state == RaftState.Follower && Volatile.Read(ref _appendsUnderWay) > 0;

    private void LogCampaign(int proposedTerm)
    {
        var heardAt = Volatile.Read(ref _leaderHeardAt);
        LogStartingPreVote(
            proposedTerm,
            heardAt == 0 ? -1 : MillisecondsSince(heardAt),
            Volatile.Read(ref _lastAppendTookMs),
            Volatile.Read(ref _appendsUnderWay));
    }

    // A round of the heartbeat loop that starts later than three intervals after the one before: the followers'
    // election timers run meanwhile.
    private void NoteHeartbeatRound(ref long lastRound)
    {
        var now = Stopwatch.GetTimestamp();
        if (lastRound != 0)
        {
            var since = (long)Stopwatch.GetElapsedTime(lastRound, now).TotalMilliseconds;
            if (since > 3L * _config.RaftHeartbeatIntervalMs)
                LogHeartbeatRoundLate(NodeId, since, _config.RaftHeartbeatIntervalMs);
        }

        lastRound = now;
    }

    private void NoteAppendSent(int peerId, long started)
    {
        var took = MillisecondsSince(started);
        if (took >= _config.RaftElectionTimeoutMinMs)
            LogSendTookLong(NodeId, peerId, took, _config.RaftElectionTimeoutMinMs);
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Starting pre-vote for proposed term {ProposedTerm}: a leader's last request arrived {SilenceMs} ms ago, "
            + "the last one answered took {LastAppendMs} ms here, {UnderWay} under way")]
    private partial void LogStartingPreVote(int proposedTerm, long silenceMs, long lastAppendMs, int underWay);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "[node {NodeId}] took {TookMs} ms to answer the leader's request, the election timeout starts at {ElectionTimeoutMinMs} ms")]
    private partial void LogAppendTookLong(int nodeId, long tookMs, int electionTimeoutMinMs);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "[node {NodeId}] The leader's heartbeat round started {SinceMs} ms after the one before, {IntervalMs} ms is the interval")]
    private partial void LogHeartbeatRoundLate(int nodeId, long sinceMs, int intervalMs);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "[node {NodeId}] A request to node {PeerId} took {TookMs} ms to be answered, its election timeout starts at {ElectionTimeoutMinMs} ms")]
    private partial void LogSendTookLong(int nodeId, int peerId, long tookMs, int electionTimeoutMinMs);
}
