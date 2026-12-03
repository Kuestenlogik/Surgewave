using System.Collections.Concurrent;
using System.Diagnostics;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A follower that is at work on a request of its leader has heard from its leader (#350).
/// </summary>
/// <remarks>
/// The election timer was restarted when a request arrived and ran while the node applied the entries and wrote them
/// to its disk. The leader sends a peer one request at a time, so for as long as that took it sent the node nothing
/// new: on a loaded machine, where it took 600 ms against an election timeout of 150 to 300, the followers campaigned
/// against a leader that was up and sending on time — and since both were at work on the same entries, each had not
/// heard from the leader "recently" and gave the other its pre-vote.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftFollowerAtWorkTests : IAsyncDisposable
{
    private const int ElectionTimeoutMinMs = 60;
    private const int ElectionTimeoutMaxMs = 61;

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-at-work-" + Guid.NewGuid().ToString("N"));

    [Fact]
    public async Task AFollowersElectionTimerRunsFromItsAnswerToTheLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new Transport();
        var machine = new HeldStateMachine();
        await using var follower = NewNode(transport, machine);
        await follower.StartAsync(ct);

        // An entry, and then its commit, which the node applies: there it is held.
        Assert.True((await follower.HandleAppendEntriesAsync(Append(entries: [Entry(1)], commit: 0), ct)).Success);
        var atWork = Task.Run(() => follower.HandleAppendEntriesAsync(Append(prevIndex: 1, commit: 1), ct), ct);
        await machine.Applying.WaitAsync(ct);

        // Time itself is what is tested: the timer that started with the request's arrival has run out more than
        // once when the node is let go.
        await Task.Delay(TimeSpan.FromMilliseconds(4 * ElectionTimeoutMaxMs), ct);
        Assert.Empty(transport.AskedForAVote);
        var letGo = Stopwatch.GetTimestamp();
        machine.LetGo();
        Assert.True((await atWork).Success);

        // The leader is silent from here, and the node campaigns a whole election timeout after its answer, not
        // the moment it is free. A bound from below only: a loaded machine makes it later, never earlier.
        await transport.Asked.Task.WaitAsync(ct);
        Assert.True(
            Stopwatch.GetElapsedTime(letGo) >= TimeSpan.FromMilliseconds(ElectionTimeoutMinMs),
            $"campaigned {Stopwatch.GetElapsedTime(letGo).TotalMilliseconds:F0} ms after its answer");
    }

    [Fact]
    public async Task AFollowerAtWorkOnItsLeadersRequestGivesNoPreVote()
    {
        var ct = TestContext.Current.CancellationToken;
        var machine = new HeldStateMachine();

        // An election timeout long enough that no load on the machine stands between the node's answer and the
        // question: the node is asked while it is at work, or right after its answer, never a timeout after it.
        const int electionTimeoutMs = 500;
        await using var follower = NewNode(new Transport(), machine, electionTimeoutMs);

        Assert.True((await follower.HandleAppendEntriesAsync(Append(entries: [Entry(1)], commit: 0), ct)).Success);
        var atWork = Task.Run(() => follower.HandleAppendEntriesAsync(Append(prevIndex: 1, commit: 1), ct), ct);
        await machine.Applying.WaitAsync(ct);

        // The other follower, at work on the same entries for as long, has campaigned and asks: the request arrived
        // longer ago than an election timeout.
        await Task.Delay(TimeSpan.FromMilliseconds(electionTimeoutMs + 100), ct);
        var asking = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var asked = Task.Run(
            () =>
            {
                asking.TrySetResult();
                return follower.HandlePreVoteAsync(new PreVoteRequest(ProposedTerm: 2, CandidateId: 3, LastLogIndex: 1, LastLogTerm: 1), ct);
            },
            ct);
        await asking.Task.WaitAsync(ct);
        machine.LetGo();

        Assert.False((await asked).VoteGranted);
        Assert.True((await atWork).Success);
    }

    [Fact]
    public async Task AFollowerWhoseLeaderIsSilentCampaignsAsBefore()
    {
        // The other side: nothing of this holds a follower back whose leader has gone.
        var ct = TestContext.Current.CancellationToken;
        var transport = new Transport();
        await using var follower = NewNode(transport, new HeldStateMachine());
        await follower.StartAsync(ct);

        Assert.True((await follower.HandleAppendEntriesAsync(Append(entries: [Entry(1)], commit: 0), ct)).Success);

        await transport.Asked.Task.WaitAsync(ct);
        Assert.Contains(1, transport.AskedForAVote);
    }

    private static RaftLogEntry Entry(long index) => new()
    {
        Term = 1, Index = index, CommandType = MetadataCommandType.BrokerRegistered, Data = [], Timestamp = 0,
    };

    private static AppendEntriesRequest Append(long prevIndex = 0, RaftLogEntry[]? entries = null, long commit = 0) =>
        new(Term: 1, LeaderId: 1, PrevLogIndex: prevIndex, PrevLogTerm: prevIndex == 0 ? 0 : 1, Entries: entries ?? [], LeaderCommit: commit);

    private RaftNode NewNode(Transport transport, HeldStateMachine machine, int electionTimeoutMinMs = ElectionTimeoutMinMs)
    {
        var config = new ClusteringConfig
        {
            BrokerId = 2,
            RaftElectionTimeoutMinMs = electionTimeoutMinMs,
            RaftElectionTimeoutMaxMs = electionTimeoutMinMs + 1,
            RaftHeartbeatIntervalMs = 20,
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = _directory,
        };

        return new RaftNode(
            NullLogger<RaftNode>.Instance,
            config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            transport,
            machine,
            new Voters());
    }

    public ValueTask DisposeAsync()
    {
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a test host still holding the log file is not a failure */ }
        return ValueTask.CompletedTask;
    }

    private sealed class Voters : IRaftVoterSet
    {
        public IReadOnlyList<int> VoterIds { get; } = [1, 2, 3];

        public int Majority => 2;
    }

    // Holds the node in the application of an entry until it is let go, as a slow state machine or disk does.
    private sealed class HeldStateMachine : IRaftStateMachine
    {
        private readonly TaskCompletionSource _applying = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _letGo = new();

        public Task Applying => _applying.Task;

        public void LetGo() => _letGo.Set();

        public void Apply(RaftLogEntry entry)
        {
            _applying.TrySetResult();
            _letGo.Wait();
        }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }

    // Peers that refuse every vote: what the node asks is recorded, and it wins nothing.
    private sealed class Transport : IRaftTransport
    {
        public ConcurrentQueue<int> AskedForAVote { get; } = new();

        public TaskCompletionSource Asked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<int> GetPeerIds() => [1, 3];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
        {
            AskedForAVote.Enqueue(peerId);
            Asked.TrySetResult();
            return Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, false));
        }

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
            Task.FromResult(new RequestVoteResponse(request.Term, false));

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) =>
            Task.FromResult(new AppendEntriesResponse(request.Term, false, 0));
    }
}
