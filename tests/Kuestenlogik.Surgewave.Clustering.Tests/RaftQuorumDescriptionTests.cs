using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The quorum of the metadata log as its leader describes it for DescribeQuorum (#340).
/// </summary>
/// <remarks>
/// Only the leader knows how far each replica is. A follower answered for the others from what it had left of a term
/// it led, or with nothing; the voters were the registered brokers among the Raft peers, not the voter set; a replica
/// the leader had not heard from was at offset 0, and the leader's own last fetch was the current time.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftQuorumDescriptionTests : IAsyncDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly List<string> _directories = [];

    [Fact]
    public async Task TheLeaderDescribesEveryVoterAndObserverAsFarAsItHasHeardFromThem()
    {
        var ct = TestContext.Current.CancellationToken;

        // Voters 1, 2 and 3, of which 3 never answers an AppendEntries; 4 receives the log without voting.
        await using var node = NewNode(new ScriptedTransport(peers: [2, 3, 4], silent: 3), voters: [1, 2, 3]);
        await node.StartAsync(ct);
        Assert.True(await node.WaitForLeadershipAsync(Bound), "the node never led");

        // Committed by 1 and 2: the leader has heard 2 hold the entry.
        var index = await node.ProposeAsync(MetadataCommandType.Noop, [1], ct);
        Assert.True(await node.WaitForCommitAsync(index, Bound, ct));

        var now = DateTimeOffset.UtcNow;
        var quorum = node.DescribeQuorum(now);

        Assert.NotNull(quorum);
        Assert.Equal(1, quorum.LeaderId);
        Assert.Equal(node.CurrentTerm, quorum.LeaderEpoch);
        Assert.True(quorum.HighWatermark >= index);
        Assert.Equal([1, 2, 3], quorum.Voters.Select(v => v.NodeId));
        Assert.Equal([4], quorum.Observers.Select(o => o.NodeId));

        // The leader: all of its log, no fetch, caught up now.
        Assert.Equal(new QuorumReplica(1, node.LastLogIndex, -1, now.ToUnixTimeMilliseconds()), quorum.Voters[0]);

        // The voter that answered holds the entry, and was caught up when the leader sent it.
        var answered = quorum.Voters[1];
        Assert.True(answered.LogEndOffset >= index);
        Assert.True(answered.LastFetchTimestamp > 0);
        Assert.True(answered.LastCaughtUpTimestamp > 0);

        // The voter that never answered: unknown, not offset 0.
        Assert.Equal(new QuorumReplica(3, -1, -1, -1), quorum.Voters[2]);
    }

    [Fact]
    public async Task ANodeThatDoesNotLeadDescribesNothing()
    {
        // Not started: a follower, which knows neither how far the others are nor when they were last heard.
        await using var node = NewNode(new ScriptedTransport(peers: [2, 3], silent: -1), voters: [1, 2, 3]);

        Assert.Null(node.DescribeQuorum(DateTimeOffset.UtcNow));
    }

    [Fact]
    public void TheLeadersAnswerToAnotherBrokerIsReadAsItWasWritten()
    {
        var quorum = new QuorumDescription(
            LeaderId: 2, LeaderEpoch: 7, HighWatermark: 41,
            Voters: [new(1, 41, 1_700_000_000_000, 1_700_000_000_001), new(2, 42, -1, 1_700_000_000_002), new(3, -1, -1, -1)],
            Observers: [new(4, 40, 1_700_000_000_003, -1)],
            VoterSet: new RaftConfiguration
            {
                ConfigurationSequence = 2,
                Voters =
                [
                    new RaftVoter { NodeId = 1, DirectoryId = Guid.Empty, Listeners = [] },
                    new RaftVoter
                    {
                        NodeId = 3,
                        DirectoryId = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"),
                        Listeners = [new RaftListener { Name = "REPLICATION", Host = "node-3", Port = 9003 }],
                    },
                ],
            });

        var read = RoundTrip(new DescribeQuorumResponsePayload(ClusterRpcStatus.None, quorum));

        Assert.Equal(ClusterRpcStatus.None, read.Status);
        Assert.NotNull(read.Quorum);
        Assert.Equal((2, 7, 41L), (read.Quorum.LeaderId, read.Quorum.LeaderEpoch, read.Quorum.HighWatermark));
        Assert.Equal(quorum.Voters, read.Quorum.Voters);
        Assert.Equal(quorum.Observers, read.Quorum.Observers);

        // The voter set of the leader's log comes with it (#347): the directory and endpoints of a voter are the
        // leader's as its offsets are.
        Assert.NotNull(read.Quorum.VoterSet);
        Assert.Equal([1, 3], read.Quorum.VoterSet.Voters.Select(v => v.NodeId));
        Assert.Equal(quorum.VoterSet!.Voters[1].DirectoryId, read.Quorum.VoterSet.Voters[1].DirectoryId);
        Assert.Equal(quorum.VoterSet.Voters[1].Listeners.Single(), read.Quorum.VoterSet.Voters[1].Listeners.Single());

        // And a description with none is read as one.
        var none = RoundTrip(new DescribeQuorumResponsePayload(ClusterRpcStatus.None, quorum with { VoterSet = null }));
        Assert.Null(none.Quorum!.VoterSet);
    }

    [Fact]
    public void ANodeThatDoesNotLeadAnswersAnotherBrokerNotController()
    {
        var read = RoundTrip(new DescribeQuorumResponsePayload(ClusterRpcStatus.NotController, null));

        Assert.Equal(ClusterRpcStatus.NotController, read.Status);
        Assert.Null(read.Quorum);
    }

    private static DescribeQuorumResponsePayload RoundTrip(DescribeQuorumResponsePayload payload)
    {
        var buffer = new byte[payload.EstimateSize()];
        var writer = new SurgewavePayloadWriter(buffer);
        payload.Write(ref writer);
        var reader = new SurgewavePayloadReader(buffer);
        return DescribeQuorumResponsePayload.Read(ref reader);
    }

    private RaftNode NewNode(IRaftTransport transport, int[] voters)
    {
        var directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-quorum-" + Guid.NewGuid().ToString("N"));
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
            new FixedVoterSet(voters));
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

    /// <summary>Every peer grants its pre-vote and vote and holds what it is sent; the silent one answers no AppendEntries.</summary>
    private sealed class ScriptedTransport(int[] peers, int silent) : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => peers;

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, true));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => Task.FromResult(new RequestVoteResponse(request.Term, true));

        public async Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
        {
            if (peerId == silent)
                await new TaskCompletionSource().Task.WaitAsync(ct).ConfigureAwait(false); // answered never
            return new AppendEntriesResponse(request.Term, true, request.PrevLogIndex + request.Entries.Length);
        }
    }

    private sealed class NoOpStateMachine : IRaftStateMachine
    {
        public void Apply(RaftLogEntry entry) { }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }
}
