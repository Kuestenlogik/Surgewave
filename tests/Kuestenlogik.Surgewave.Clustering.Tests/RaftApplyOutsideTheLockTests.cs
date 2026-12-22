using Kuestenlogik.Surgewave.Clustering.Raft;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// An entry that takes long to apply does not take the node out of the quorum meanwhile (#360): it answers a candidate,
/// and one that leads goes on with its heartbeats.
/// </summary>
/// <remarks>
/// Entries were applied under the node's lock. A topic of fifty partitions took a loaded machine two hundred
/// milliseconds, longer than the shortest election timeout.
/// </remarks>
public sealed class RaftApplyOutsideTheLockTests : IAsyncDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-apply-" + Guid.NewGuid().ToString("N"));
    private readonly HeldStateMachine _applied = new();

    [Fact]
    public async Task AFollowerAnswersACandidateWhileItAppliesAnEntry()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var node = await NodeAsync(new CountingTransport(), ct);

        var append = Task.Run(() => node.HandleAppendEntriesAsync(
            new AppendEntriesRequest(1, 2, 0, 0, [Entry(1), Entry(2)], LeaderCommit: 2), ct), ct);
        await _applied.Applying.Task.WaitAsync(Bound, ct);

        var preVote = await Task.Run(() => node.HandlePreVoteAsync(new PreVoteRequest(2, 3, 2, 1), ct), ct).WaitAsync(Bound, ct);
        var vote = await Task.Run(() => node.HandleRequestVoteAsync(new RequestVoteRequest(2, 3, 2, 1), ct), ct).WaitAsync(Bound, ct);

        Assert.False(preVote.VoteGranted); // it hears from a leader, at this very moment
        Assert.True(vote.VoteGranted);
        Assert.Equal(2, node.CommitIndex);
        Assert.Equal(0, node.LastAppliedIndex);
        Assert.False(await node.WaitForCommitAsync(1, TimeSpan.FromMilliseconds(20), ct));

        _applied.Release();
        await append.WaitAsync(Bound, ct);
        Assert.True(await node.WaitForCommitAsync(2, Bound, ct));
        Assert.Equal([1, 2], _applied.Indexes);
    }

    [Fact]
    public async Task ALeaderGoesOnWithItsHeartbeatsWhileItAppliesAnEntry()
    {
        var ct = TestContext.Current.CancellationToken;
        var transport = new CountingTransport();
        await using var node = await NodeAsync(transport, ct);
        await node.StartAsync(ct);
        await UntilAsync(() => node.IsLeader, ct);

        var proposed = await node.ProposeAsync(MetadataCommandType.TopicCreated, [], ct);
        await _applied.Applying.Task.WaitAsync(Bound, ct);

        var sent = transport.Sent;
        await UntilAsync(() => transport.Sent >= sent + 6, ct);
        Assert.True(node.LastAppliedIndex < proposed);

        _applied.Release();
        Assert.True(await node.WaitForCommitAsync(proposed, Bound, ct));
        Assert.True(node.IsLeader);
    }

    private static async Task UntilAsync(Func<bool> condition, CancellationToken ct)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(Bound);
        while (!condition())
            await Task.Delay(5, bounded.Token);
    }

    private static RaftLogEntry Entry(long index)
        => new() { Term = 1, Index = index, CommandType = MetadataCommandType.TopicCreated, Data = [] };

    private async Task<RaftNode> NodeAsync(IRaftTransport transport, CancellationToken ct)
    {
        var config = new ClusteringConfig
        {
            BrokerId = 1,
            Host = "localhost",
            Port = 9091,
            RaftDataDirectory = _directory,
            RaftElectionTimeoutMinMs = 150,
            RaftElectionTimeoutMaxMs = 300,
            RaftHeartbeatIntervalMs = 25,
            RaftPeerDiscoveryTimeoutSeconds = 0,
        };
        var persistence = new RaftPersistence(NullLogger<RaftPersistence>.Instance, config);
        var node = new RaftNode(NullLogger<RaftNode>.Instance, config, persistence, transport, _applied, new Voters());
        await node.LoadAsync(ct);
        return node;
    }

    public ValueTask DisposeAsync()
    {
        _applied.Dispose();
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a node still holding its log file is not a failure */ }
        return ValueTask.CompletedTask;
    }

    private sealed class Voters : IRaftVoterSet
    {
        public IReadOnlyList<int> VoterIds { get; } = [1, 2, 3];

        public int Majority => 2;
    }

    // Two peers that agree with everything.
    private sealed class CountingTransport : IRaftTransport
    {
        private int _sent;

        public int Sent => Volatile.Read(ref _sent);

        public IReadOnlyList<int> GetPeerIds() => [2, 3];

        public Task<bool> IsPeerReachableAsync(int id, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int id, PreVoteRequest request, CancellationToken ct)
            => Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, true));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int id, RequestVoteRequest request, CancellationToken ct)
            => Task.FromResult(new RequestVoteResponse(request.Term, true));

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int id, AppendEntriesRequest request, CancellationToken ct)
        {
            Interlocked.Increment(ref _sent);
            return Task.FromResult(new AppendEntriesResponse(request.Term, true, request.PrevLogIndex + request.Entries.Length));
        }
    }

    // Holds the first entry until it is told to go on.
    private sealed class HeldStateMachine : IRaftStateMachine, IDisposable
    {
        private readonly ManualResetEventSlim _go = new();
        private readonly List<long> _indexes = [];

        public TaskCompletionSource Applying { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<long> Indexes => _indexes;

        public void Release() => _go.Set();

        public void Apply(RaftLogEntry entry)
        {
            Applying.TrySetResult();
            _go.Wait(Bound);
            _indexes.Add(entry.Index);
        }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;

        public void Dispose() => _go.Dispose();
    }
}
