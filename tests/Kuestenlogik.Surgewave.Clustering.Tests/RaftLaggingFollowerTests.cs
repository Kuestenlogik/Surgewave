using Kuestenlogik.Surgewave.Clustering.Raft;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A leader brings a follower that is far behind up to date in a few requests, however far behind it is.
/// </summary>
/// <remarks>
/// A new leader takes every follower to hold its whole log. One that did not went back by one entry with each heartbeat,
/// so a node that had missed fifteen hundred entries got none for the first fifteen hundred heartbeats.
/// </remarks>
public sealed class RaftLaggingFollowerTests : IAsyncDisposable
{
    private const int LeaderEntries = 2_000;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-lag-" + Guid.NewGuid().ToString("N"));

    // The leader's log: ten entries of term 1, the rest of term 3.
    [Theory]
    [InlineData(0, 0)] // an empty log
    [InlineData(3, 0)] // the leader's, and short
    [InlineData(10, 1_500)] // entries of a term that lost, behind the leader's
    [InlineData(10, 2_500)] // and more of them than the leader has
    public async Task AFollowerFarBehindCatchesUpInAFewRequests(int ofTerm1, int ofTerm2)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var follower = await NodeAsync(2, new DirectTransport(1), [.. Entries(1, ofTerm1, term: 1), .. Entries(ofTerm1 + 1, ofTerm2, term: 2)], ct);
        var toFollower = new DirectTransport(2) { Peer = follower };
        await using var leader = await NodeAsync(1, toFollower, [.. Entries(1, 10, term: 1), .. Entries(11, LeaderEntries - 10, term: 3)], ct);

        await leader.StartAsync(ct);

        // The two make the quorum, so nothing is committed before the follower has it.
        Assert.True(await leader.WaitForCommitAsync(LeaderEntries, Bound, ct));
        Assert.InRange(toFollower.Refused, 1, 3);
        Assert.Equal(leader.LastLogIndex, follower.LastLogIndex);
    }

    private static IEnumerable<RaftLogEntry> Entries(int from, int count, int term) => Enumerable.Range(from, count)
        .Select(i => new RaftLogEntry { Term = term, Index = i, CommandType = MetadataCommandType.Noop, Data = [] });

    // The follower is never started, so it does not campaign: it answers what it is asked.
    private async Task<RaftNode> NodeAsync(int id, IRaftTransport transport, RaftLogEntry[] log, CancellationToken ct)
    {
        var config = new ClusteringConfig
        {
            BrokerId = id,
            Host = "localhost",
            Port = 9090 + id,
            RaftDataDirectory = Path.Combine(_directory, id.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            RaftElectionTimeoutMinMs = 150,
            RaftElectionTimeoutMaxMs = 300,
            RaftHeartbeatIntervalMs = 25,
            RaftPeerDiscoveryTimeoutSeconds = 0,
        };
        var persistence = new RaftPersistence(NullLogger<RaftPersistence>.Instance, config);
        await persistence.AppendEntriesAsync(log);
        await persistence.SaveStateAsync(log.Length == 0 ? 0 : log[^1].Term, null, ct);
        var node = new RaftNode(NullLogger<RaftNode>.Instance, config, persistence, transport, new NoOpStateMachine(), new Voters());
        await node.LoadAsync(ct);
        return node;
    }

    public ValueTask DisposeAsync()
    {
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a node still holding its log file is not a failure */ }
        return ValueTask.CompletedTask;
    }

    private sealed class Voters : IRaftVoterSet
    {
        public IReadOnlyList<int> VoterIds { get; } = [1, 2];

        public int Majority => 2;
    }

    // Hands each request to the other node itself.
    private sealed class DirectTransport(int peerId) : IRaftTransport
    {
        private int _refused;

        public RaftNode? Peer { get; init; }

        public int Refused => Volatile.Read(ref _refused);

        public IReadOnlyList<int> GetPeerIds() => [peerId];

        public Task<bool> IsPeerReachableAsync(int id, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int id, PreVoteRequest request, CancellationToken ct) =>
            Peer!.HandlePreVoteAsync(request, ct);

        public Task<RequestVoteResponse> SendRequestVoteAsync(int id, RequestVoteRequest request, CancellationToken ct) =>
            Peer!.HandleRequestVoteAsync(request, ct);

        public async Task<AppendEntriesResponse> SendAppendEntriesAsync(int id, AppendEntriesRequest request, CancellationToken ct)
        {
            var response = await Peer!.HandleAppendEntriesAsync(request, ct);
            if (!response.Success)
                Interlocked.Increment(ref _refused);
            return response;
        }
    }

    private sealed class NoOpStateMachine : IRaftStateMachine
    {
        public void Apply(RaftLogEntry entry) { }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }
}
