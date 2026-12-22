using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// One vote per voter per term, and so at most one leader per term (#213).
/// </summary>
/// <remarks>
/// A node that became follower within its term — a candidate hearing from that term's leader, a leader stepping down —
/// forgot the vote it had cast in the term and could cast a second one, for a node that started its campaign for the
/// same term from the term before. Two nodes then led one term; the one that heard from the other stayed leader and
/// named the other as leader, the state a three-broker stack showed.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftVoteSafetyTests : IAsyncDisposable
{
    private readonly List<string> _directories = [];

    [Fact]
    public async Task ACandidateThatHearsFromItsTermsLeader_KeepsItsVoteForThatTerm()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new ScriptedTransport { HoldVotes = true };
        await using var node = NewNode(transport);
        await node.StartAsync(ct);

        // A candidate for term 1, its vote cast for itself, the answers still out.
        await transport.VoteRequested.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.Equal(1, node.CurrentTerm);

        // Node 2 won term 1 and says so.
        Assert.True((await node.HandleAppendEntriesAsync(new AppendEntriesRequest(1, 2, 0, 0, [], 0), ct)).Success);
        Assert.False(node.IsLeader);

        // Node 3, campaigning for term 1 from term 0, asks for this node's vote: it was cast already.
        var vote = await node.HandleRequestVoteAsync(new RequestVoteRequest(1, 3, 100, 1), ct);
        Assert.False(vote.VoteGranted);
    }

    [Fact]
    public async Task ALeaderThatStepsDown_KeepsItsVoteForThatTerm()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new ScriptedTransport();
        await using var node = NewNode(transport);
        await node.StartAsync(ct);
        Assert.True(await node.WaitForLeadershipAsync(TimeSpan.FromSeconds(30)), "the node never led");
        var term = node.CurrentTerm;

        await node.StepDownAsync();

        var vote = await node.HandleRequestVoteAsync(new RequestVoteRequest(term, 3, 100, term), ct);
        Assert.False(vote.VoteGranted);
    }

    [Theory]
    [InlineData("theirs", false)]
    [InlineData("ours", true)]
    [InlineData(null, true)] // A node that has not joined yet, or one of a version that names no cluster.
    public async Task ACandidateOfAnotherClusterGetsNoVoteAndLeavesTheTermAsItIs(string? itsCluster, bool granted)
    {
        // A voter with another cluster id took part in the elections, and won them (#245).
        var ct = TestContext.Current.CancellationToken;
        await using var node = NewNode(new ScriptedTransport());
        node.SetClusterIdentity(new ClusterIdManager("ours", Path.GetTempPath(), NullLogger<ClusterIdManager>.Instance));

        var preVote = await node.HandlePreVoteAsync(new PreVoteRequest(7, 3, 100, 6, itsCluster), ct);
        Assert.Equal(granted, preVote.VoteGranted);
        Assert.True(preVote.Term <= 6, "a refusal in the candidate's proposed term or a later one makes it step down");

        var vote = await node.HandleRequestVoteAsync(new RequestVoteRequest(7, 3, 100, 6, itsCluster), ct);
        Assert.Equal(new RequestVoteResponse(7, granted), vote);
        Assert.Equal(granted ? 7 : 0, node.CurrentTerm);
    }

    [Fact]
    public async Task ACandidateNamesItsCluster()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new ScriptedTransport();
        await using var node = NewNode(transport);
        node.SetClusterIdentity(new ClusterIdManager("ours", Path.GetTempPath(), NullLogger<ClusterIdManager>.Instance));

        await node.StartAsync(ct);
        Assert.True(await node.WaitForLeadershipAsync(TimeSpan.FromSeconds(30)), "the node never led");

        Assert.All(transport.NamedClusters, named => Assert.Equal("ours", named));
        Assert.True(transport.NamedClusters.Count >= 2, "a pre-vote and a vote");
    }

    [Fact]
    public async Task ALeaderThatHearsFromAnotherLeaderOfItsTerm_FollowsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new ScriptedTransport();
        await using var node = NewNode(transport);
        await node.StartAsync(ct);
        Assert.True(await node.WaitForLeadershipAsync(TimeSpan.FromSeconds(30)), "the node never led");
        var term = node.CurrentTerm;

        // The peers stand by the other leader from here: with their pre-votes this node, a follower again, won the
        // next term when its election timeout of 100 to 200 ms ran out before the assertions below were reached,
        // and was a leader again, of another term.
        transport.RefusePreVotes = true;
        await node.HandleAppendEntriesAsync(new AppendEntriesRequest(term, 2, 0, 0, [], 0), ct);

        // Never "Leader, leader 2": a node that names another leader is not one.
        Assert.False(node.IsLeader);
        Assert.Equal(2, node.LeaderId);
    }

    [Fact]
    public async Task ALeaderThatAPeerDeposesSendsNoEntriesInTheTermItDoesNotLead()
    {
        // The request to a peer was put together outside the node's lock, from the term the node had by then: a
        // leader that one peer's answer had just deposed sent the next peer its entries under the new term, which
        // another node leads. That node took it for a second leader of its term, followed it, and replaced entries
        // it had committed with the deposed leader's (#342).
        var ct = TestContext.Current.CancellationToken;
        var transport = new ScriptedTransport();
        await using var node = NewNode(transport);
        await node.StartAsync(ct);
        Assert.True(await node.WaitForLeadershipAsync(TimeSpan.FromSeconds(30)), "the node never led");

        // The next peer asked answers from a newer term; the node is a follower from then and is granted no
        // pre-vote. Its first campaign, an election timeout later, says the round that deposed it is over.
        transport.RefusePreVotes = true;
        transport.Depose = true;
        await transport.CampaignedAfterDeposed.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.False(node.IsLeader);
        Assert.Empty(transport.SentAfterDeposed);
    }

    private RaftNode NewNode(IRaftTransport transport)
    {
        var directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-votes-" + Guid.NewGuid().ToString("N"));
        _directories.Add(directory);
        var config = new ClusteringConfig
        {
            BrokerId = 1,
            RaftElectionTimeoutMinMs = 100,
            RaftElectionTimeoutMaxMs = 200,
            RaftHeartbeatIntervalMs = 25,
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = directory,
        };

        return new RaftNode(
            NullLogger<RaftNode>.Instance,
            config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            transport,
            new NoOpStateMachine(),
            new FixedVoterSet([1, 2, 3]));
    }

    public ValueTask DisposeAsync()
    {
        foreach (var directory in _directories)
        {
            try { if (Directory.Exists(directory)) Directory.Delete(directory, recursive: true); }
            catch (IOException) { /* a test host still holding the log file is not a failure */ }
        }
        return ValueTask.CompletedTask;
    }

    private sealed class FixedVoterSet(IReadOnlyList<int> voterIds) : IRaftVoterSet
    {
        public IReadOnlyList<int> VoterIds { get; } = voterIds;

        public int Majority => (VoterIds.Count / 2) + 1;
    }

    /// <summary>Peers 2 and 3 grant every pre-vote and vote; with <see cref="HoldVotes"/> the votes never come back.</summary>
    private sealed class ScriptedTransport : IRaftTransport
    {
        public bool HoldVotes { get; init; }

        /// <summary>The cluster id in each request for a pre-vote or a vote.</summary>
        public ConcurrentQueue<string?> NamedClusters { get; } = new();

        /// <summary>From when it is set, the peers grant no pre-vote: they hear from a leader.</summary>
        public volatile bool RefusePreVotes;

        public TaskCompletionSource VoteRequested { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>From when it is set, the next peer that is sent entries answers from the term after the request's.</summary>
        public volatile bool Depose;

        private int _deposed;

        /// <summary>What the node sent its peers after one of them had deposed it.</summary>
        public ConcurrentQueue<AppendEntriesRequest> SentAfterDeposed { get; } = new();

        /// <summary>Completes when the deposed node asks for a pre-vote, which it does an election timeout later.</summary>
        public TaskCompletionSource CampaignedAfterDeposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<int> GetPeerIds() => [2, 3];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
        {
            NamedClusters.Enqueue(request.ClusterId);
            if (Volatile.Read(ref _deposed) == 1)
                CampaignedAfterDeposed.TrySetResult();
            return Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, !RefusePreVotes));
        }

        public async Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
        {
            NamedClusters.Enqueue(request.ClusterId);
            VoteRequested.TrySetResult();
            if (HoldVotes)
                await new TaskCompletionSource().Task.WaitAsync(ct).ConfigureAwait(false); // answered never
            return new RequestVoteResponse(request.Term, true);
        }

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
        {
            if (Depose)
            {
                // Answered at once, as the other answers here: the node goes on to its next peer in the same round.
                if (Interlocked.Exchange(ref _deposed, 1) == 0)
                    return Task.FromResult(new AppendEntriesResponse(request.Term + 1, false, 0));
                SentAfterDeposed.Enqueue(request);
            }

            return Task.FromResult(new AppendEntriesResponse(request.Term, true, request.PrevLogIndex + request.Entries.Length));
        }
    }

    private sealed class NoOpStateMachine : IRaftStateMachine
    {
        public void Apply(RaftLogEntry entry) { }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }
}
