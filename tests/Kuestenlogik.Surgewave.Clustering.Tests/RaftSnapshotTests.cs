using System.Collections.Concurrent;
using System.Globalization;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A snapshot takes the place of the first entries of the metadata log (#354): on disk, in memory, for a node that starts
/// and for one that is too far behind.
/// </summary>
public sealed class RaftSnapshotTests : IAsyncDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-snapshot-" + Guid.NewGuid().ToString("N"));
    private readonly Network _network = new();
    private readonly ConcurrentDictionary<int, Numbers> _machines = new();
    private int[] _configuredVoters = [1];
    private int _every = 10;
    private int _retained = 3;

    [Fact]
    public async Task ANodeTakesASnapshot_DropsWhatItCovers_AndStartsFromItAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var node = await StartedAsync(1, ct);
        await ProposeAsync(node, 25, ct);
        await UntilAsync(() => node.LogStartIndex > 1, ct);
        var applied = _machines[1].Applied;
        Assert.Equal(25, applied.Count);

        for (var start = 0; start < 3; start++)
        {
            await StopAsync(1);
            var persistence = NewPersistence(1);
            var entries = await persistence.LoadLogAsync(ct);
            Assert.True(persistence.LogBase.Index > 0, "the log on disk was never cut");
            Assert.Equal(persistence.LogBase.Index + 1, entries[0].Index);
            Assert.True(persistence.LoadLatestSnapshot()!.LastIndex >= persistence.LogBase.Index);

            node = await StartedAsync(1, ct);
            await ProposeAsync(node, 1, ct);
            applied = [.. applied, applied.Count];
            Assert.Equal(applied, _machines[1].Applied);
            Assert.True(_machines[1].Restored > 0, "the node read its log from the front");
            Assert.True(node.IsCaughtUp);
        }
    }

    /// <summary>
    /// The entries a snapshot covers are dropped by writing the log anew, and nobody waited for that: a node that was
    /// stopped put its log in place of the one that the next node on this directory had written to already.
    /// </summary>
    [Fact]
    public async Task AStoppedNodeWritesItsLogNoMore_AfterASnapshotEither()
    {
        var ct = TestContext.Current.CancellationToken;
        using var rewriting = new SemaphoreSlim(0);
        using var goOn = new ManualResetEventSlim();
        var persistence = new RaftPersistence(NullLogger<RaftPersistence>.Instance, NewConfig(1), file =>
        {
            if (file.Name.EndsWith("raft-log.bin.tmp", StringComparison.Ordinal))
            {
                rewriting.Release();
                goOn.Wait(Bound);
            }

            file.Flush(flushToDisk: true);
        });
        var node = await StartedAsync(1, ct, persistence: persistence);
        // Not waited for: the commit waits for the disk, which is held.
        var proposals = Task.Run(async () =>
        {
            for (var i = 0; i < 25; i++)
                await node.ProposeAsync(MetadataCommandType.ConfigChanged, BitConverter.GetBytes(i), ct);
        }, ct);
        Assert.True(await rewriting.WaitAsync(Bound, ct));

        var stopping = StopAsync(1);
        await Task.Delay(200, ct);
        Assert.False(stopping.IsCompleted, "the node says it has stopped and writes its log still");
        goOn.Set();
        await stopping;

        Assert.True(persistence.LogWritten.IsCompleted);
        await Task.WhenAny(proposals);
    }

    [Fact]
    public async Task ANodeThatWasAwayTooLongIsSentTheSnapshot_AndThenTheEntriesBehindIt()
    {
        var ct = TestContext.Current.CancellationToken;
        _configuredVoters = [1, 2, 3];
        var leader = await StartedQuorumAsync(ct);
        await StopAsync(3);

        // More than one request carries.
        _machines[1].Ballast = _machines[2].Ballast = 2_500_000;
        await ProposeAsync(leader, 40, ct);
        // The last snapshot is due no more: there is none that is newer.
        await UntilAsync(() => leader.CommitIndex - leader.SnapshotIndex < _every && leader.LogStartIndex > leader.SnapshotIndex - _retained, ct);

        await StartedAsync(3, ct);
        await UntilAsync(() => _machines[3].Applied.Count == 40, ct);
        Assert.Equal(_machines[1].Applied, _machines[3].Applied);
        // Twice where the leader had read the one before already when the node came back.
        Assert.InRange(_machines[3].Restored, 1, 2);
        Assert.True(_network.Pieces >= 3, $"the snapshot came in {_network.Pieces} pieces");

        // It goes on as any other, is part of the majority, and starts on what it was sent.
        await StopAsync(2);
        await ProposeAsync(leader, 1, ct);
        await UntilAsync(() => _machines[3].Applied.Count == 41 && _network.Nodes[3].IsCaughtUp, ct);
        await StopAsync(3);
        await StartedAsync(3, ct);
        await UntilAsync(() => _machines[3].Applied.Count == 41 && _network.Nodes[3].IsCaughtUp, ct);
    }

    /// <summary>
    /// The ticket's: the entry that named the voters is gone, and the nodes go by the voters of the snapshot, one that
    /// was added among them, and not by those of their configuration.
    /// </summary>
    [Fact]
    public async Task ANodeThatStartsFromASnapshotGoesByItsVoters()
    {
        var ct = TestContext.Current.CancellationToken;
        _retained = 0;
        await StartedAsync(2, ct);
        await StartedAsync(3, ct);
        var leader = await StartedAsync(1, ct);
        foreach (var added in new[] { 2, 3 })
            Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(added, Guid.NewGuid(), [], Bound, ct)).Outcome);
        await ProposeAsync(leader, 25, ct);
        await UntilAsync(() => _network.Nodes.Values.All(n => n.LogStartIndex > 10), ct);
        // A node without the last entry could not win the election at the end.
        await UntilAsync(() => _network.Nodes.Values.All(n => n.LastLogIndex == leader.LastLogIndex), ct);
        var voters = leader.VotersOfLog!;

        foreach (var id in new[] { 1, 2, 3 })
            await StopAsync(id);

        // Node 1 is a majority by its configuration and none by the snapshot.
        var alone = await StartedAsync(1, ct, elects: false);
        Assert.DoesNotContain(await NewPersistence(1).LoadLogAsync(ct), e => e.CommandType == MetadataCommandType.VoterChange);
        Assert.Equal(voters.Voters.Select(v => (v.NodeId, v.DirectoryId)), alone.VotersOfLog!.Voters.Select(v => (v.NodeId, v.DirectoryId)));
        Assert.Equal(voters.ConfigurationSequence, alone.VotersOfLog.ConfigurationSequence);
        alone.CampaignNow();
        Assert.False(alone.IsLeader);
        Assert.False(alone.CatchesUpAlone);

        // An added voter leads with the vote of the other one.
        await StopAsync(1);
        await StartedAsync(3, ct, elects: false);
        await StartedAsync(2, ct, elects: false);
        _network.Nodes[2].CampaignNow();
        await UntilAsync(() => _network.Nodes[2].IsLeader, ct);
        await ProposeAsync(_network.Nodes[2], 1, ct);
    }

    [Fact]
    public async Task AVoterSetThatIsCutOffGivesWayToThatOfTheSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        _retained = 0;
        _configuredVoters = [9];
        var committed = Voters(1, 2, 3);
        var persistence = NewPersistence(1);
        await persistence.SaveSnapshotAsync(new RaftSnapshot(10, 2, [], committed, 7), ct);
        await persistence.StartLogBehindAsync(10, 2);
        await persistence.AppendEntriesAsync([Entry(11, 2, MetadataCommandType.VoterChange, VoterSetEntry.Encode(Voters(1, 2, 3, 4)))]);

        var node = await StartedAsync(1, ct, elects: false);
        Assert.Equal([1, 2, 3, 4], node.VotersOfLog!.Voters.Select(v => v.NodeId));

        // Another leader's entry stands there.
        Assert.True((await node.HandleAppendEntriesAsync(new AppendEntriesRequest(3, 2, 10, 2, [Entry(11, 3)], LeaderCommit: 10), ct)).Success);
        Assert.Equal([1, 2, 3], node.VotersOfLog!.Voters.Select(v => v.NodeId));
    }

    [Fact]
    public async Task ASnapshotWhoseLogWasNotCutYetIsWhatTheNodeStartsFrom()
    {
        var ct = TestContext.Current.CancellationToken;
        var persistence = NewPersistence(1);
        await persistence.AppendEntriesAsync([.. Enumerable.Range(1, 4).Select(i => Entry(i, 1))]);
        await persistence.SaveSnapshotAsync(new RaftSnapshot(9, 3, Numbers.Write([5, 6, 7])), ct);

        var node = await StartedAsync(1, ct);
        Assert.Equal(10, node.LogStartIndex);
        Assert.Equal([5, 6, 7], _machines[1].Applied);
        await StopAsync(1);
        Assert.Equal(10, (await NewPersistence(1).LoadLogAsync(ct))[0].Index);
    }

    [Fact]
    public async Task ALogWhoseSnapshotIsGoneIsNotStartedOn()
    {
        var ct = TestContext.Current.CancellationToken;
        await NewPersistence(1).StartLogBehindAsync(9, 3);
        await Assert.ThrowsAsync<InvalidDataException>(() => StartedAsync(1, ct));
        await NewPersistence(1).SaveSnapshotAsync(new RaftSnapshot(8, 3, []), ct);
        await Assert.ThrowsAsync<InvalidDataException>(() => StartedAsync(1, ct));
    }

    [Fact]
    public async Task WithoutSnapshotsTheLogIsKeptWhole()
    {
        var ct = TestContext.Current.CancellationToken;
        _every = 0;
        var node = await StartedAsync(1, ct);
        await ProposeAsync(node, 60, ct);
        Assert.Equal(1, node.LogStartIndex);
        Assert.Equal(0, node.SnapshotIndex);
    }

    [Fact]
    public async Task TheLogFileIsCutAtItsFront_AndGoesOnBehindIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = Path.Combine(_directory, "1", "raft-log.bin");
        var log = NewPersistence(1);
        await log.AppendEntriesAsync([.. Enumerable.Range(1, 8).Select(i => Entry(i, 1, data: new byte[i * 100]))]);
        var whole = new FileInfo(file).Length;

        // One after the other without a wait in between, as they queue up behind a flush.
        _ = log.DropLogUpToAsync(3, 1);
        _ = log.AppendEntriesAsync([Entry(9, 2)]);
        _ = log.DropLogUpToAsync(2, 1); // behind what is dropped: nothing to do
        _ = log.TruncateLogAsync(7);
        await log.AppendEntriesAsync([Entry(7, 3)]);
        Assert.Equal((3, 1), log.LogBase);
        Assert.True(new FileInfo(file).Length < whole);

        log = NewPersistence(1);
        Assert.Equal([(4, 1), (5, 1), (6, 1), (7, 3)], (await log.LoadLogAsync(ct)).Select(e => (e.Index, e.Term)));
        Assert.Equal((3, 1), log.LogBase);
        await Assert.ThrowsAsync<InvalidOperationException>(() => log.AppendEntriesAsync([Entry(5, 3)]));

        // All of it, then none of it.
        log = NewPersistence(1);
        await log.DropLogUpToAsync(7, 3);
        await log.StartLogBehindAsync(20, 4);
        await log.AppendEntriesAsync([Entry(21, 4)]);
        log = NewPersistence(1);
        Assert.Equal(21, Assert.Single(await log.LoadLogAsync(ct)).Index);
        Assert.Equal((20, 4), log.LogBase);

        // A write that was torn is cut off here too, and a start that has changed is not read.
        await using (var stream = new FileStream(file, FileMode.Open))
            stream.SetLength(stream.Length - 5);
        Assert.Empty(await NewPersistence(1).LoadLogAsync(ct));
        var bytes = await File.ReadAllBytesAsync(file, ct);
        bytes[9] ^= 1;
        await File.WriteAllBytesAsync(file, bytes, ct);
        await Assert.ThrowsAsync<InvalidDataException>(() => NewPersistence(1).LoadLogAsync(ct));
    }

    [Fact]
    public async Task ASnapshotIsReadAsItWasWritten_OrNotAtAll()
    {
        var ct = TestContext.Current.CancellationToken;
        var persistence = NewPersistence(1);
        await persistence.SaveSnapshotAsync(new RaftSnapshot(9, 3, [1, 2, 3], Voters(4, 5), 8), ct);
        await persistence.SaveSnapshotAsync(new RaftSnapshot(12, 3, [4]), ct);

        var read = (await persistence.LoadSnapshotAsync(9, 3, ct))!;
        Assert.Equal([1, 2, 3], read.Data);
        Assert.Equal([4, 5], read.Voters!.Voters.Select(v => v.NodeId));
        Assert.Equal(8, read.VotersIndex);
        var latest = persistence.LoadLatestSnapshot()!;
        Assert.Equal((12, null), (latest.LastIndex, latest.Voters));

        var file = Directory.GetFiles(Path.Combine(_directory, "1", "snapshots")).Order().Last();
        var bytes = await File.ReadAllBytesAsync(file, ct);
        bytes[^1] ^= 1;
        await File.WriteAllBytesAsync(file, bytes, ct);
        Assert.Throws<InvalidDataException>(persistence.LoadLatestSnapshot);
    }

    /// <summary>
    /// A follower whose log goes on behind what the request says anything about answers with what is known to be the
    /// leader's. It answered with its own end: the entries of a deposed leader counted for the new one's.
    /// </summary>
    [Fact]
    public async Task AFollowerNeitherReportsNorCommitsEntriesTheLeaderHasNotShownToBeItsOwn()
    {
        var ct = TestContext.Current.CancellationToken;
        _configuredVoters = [1, 2, 3];
        await NewPersistence(1).AppendEntriesAsync([Entry(1, 1), Entry(2, 1), Entry(3, 1)]);
        var node = await StartedAsync(1, ct, elects: false);

        var answer = await node.HandleAppendEntriesAsync(new AppendEntriesRequest(2, 2, 1, 1, [], LeaderCommit: 3), ct);

        Assert.True(answer.Success);
        Assert.Equal(1, answer.MatchIndex);
        Assert.Equal(1, node.CommitIndex);
    }

    [Fact]
    public async Task APieceThatDoesNotFollowOnTheLastIsNotTaken()
    {
        var ct = TestContext.Current.CancellationToken;
        _configuredVoters = [1, 2, 3];
        var node = await StartedAsync(1, ct, elects: false);
        var data = Numbers.Write([1, 2, 3]);
        InstallSnapshotRequest Piece(int from, int to, int term = 2) => new(term, 2, 9, 1, 0, null, data.Length, from, data.AsMemory(from..to));

        Assert.Equal(new InstallSnapshotResponse(2, 4), await node.HandleInstallSnapshotAsync(Piece(0, 4), ct));
        Assert.Equal(new InstallSnapshotResponse(2, 0), await node.HandleInstallSnapshotAsync(Piece(8, data.Length), ct));
        Assert.Equal(new InstallSnapshotResponse(2, 0), await node.HandleInstallSnapshotAsync(Piece(0, 4, term: 1), ct));
        Assert.Equal(1, node.LogStartIndex);

        Assert.Equal(new InstallSnapshotResponse(2, data.Length), await node.HandleInstallSnapshotAsync(Piece(4, data.Length), ct));
        Assert.Equal(10, node.LogStartIndex);
        Assert.Equal(9, node.CommitIndex);
        await UntilAsync(() => _machines[1].Applied.Count == 3, ct);

        // An older one than what the node has says nothing new, and is taken off the leader's hands.
        var old = new InstallSnapshotRequest(2, 2, 5, 1, 0, null, 0, 0, ReadOnlyMemory<byte>.Empty);
        Assert.Equal(0, (await node.HandleInstallSnapshotAsync(old, ct)).Received);
        Assert.Equal(9, node.CommitIndex);
    }

    [Fact]
    public async Task ASnapshotCrossesTheWire()
    {
        var ct = TestContext.Current.CancellationToken;
        _configuredVoters = [1, 2, 3];
        var node = await StartedAsync(1, ct, elects: false);

        var tcp = new TcpPeerTransport();
        var config = NewConfig(1);
        config.Host = "127.0.0.1";
        config.ReplicationPort = 0;
        config.ReplicationBindAddress = "127.0.0.1";
        var state = new ClusterState();
        using var logs = new LogManager(Path.Combine(_directory, "logs"), new MemoryLogSegmentFactory());
        await using var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, tcp);
        await using var server = new ReplicationServer(NullLogger<ReplicationServer>.Instance, state, logs, replicas, config, tcp);
        server.SetRaftNode(node);
        await server.StartAsync(ct);

        var peers = new ClusterState();
        peers.AddBroker(new BrokerNode { BrokerId = 1, Host = "127.0.0.1", Port = 9092, ReplicationPort = server.BoundEndPoint!.Port });
        await using var leader = new RaftTransport(NullLogger<RaftTransport>.Instance, peers, new ClusteringConfig { BrokerId = 2 }, tcp);

        var data = Numbers.Write([.. Enumerable.Range(0, 1000)]);
        var voters = Voters(1, 2, 4);
        Assert.Equal(new InstallSnapshotResponse(6, 100),
            await leader.SendInstallSnapshotAsync(1, new InstallSnapshotRequest(6, 2, 50, 5, 44, voters, data.Length, 0, data.AsMemory(..100)), ct));
        Assert.Equal(new InstallSnapshotResponse(6, data.Length),
            await leader.SendInstallSnapshotAsync(1, new InstallSnapshotRequest(6, 2, 50, 5, 44, voters, data.Length, 100, data.AsMemory(100..)), ct));

        Assert.Equal(51, node.LogStartIndex);
        Assert.Equal([1, 2, 4], node.VotersOfLog!.Voters.Select(v => v.NodeId));
        await UntilAsync(() => _machines[1].Applied.Count == 1000, ct);
        Assert.Equal(new AppendEntriesResponse(6, true, 51), await leader.SendAppendEntriesAsync(1, new AppendEntriesRequest(6, 2, 50, 5, [Entry(51, 6)], 50), ct));
    }

    private static RaftConfiguration Voters(params int[] ids) => new()
    {
        ConfigurationSequence = 1,
        Voters = [.. ids.Select(id => new RaftVoter { NodeId = id, DirectoryId = Guid.NewGuid(), Listeners = [] })],
    };

    private static RaftLogEntry Entry(long index, int term, MetadataCommandType type = MetadataCommandType.Noop, byte[]? data = null) =>
        new() { Index = index, Term = term, CommandType = type, Data = data ?? [] };

    private async Task<RaftNode> StartedQuorumAsync(CancellationToken ct)
    {
        foreach (var id in _configuredVoters)
            await StartedAsync(id, ct, elects: false);
        var leader = _network.Nodes[1];
        leader.CampaignNow();
        await UntilAsync(() => leader.IsLeader && _network.Nodes.Values.All(n => n.LeaderId == 1), ct);
        return leader;
    }

    private async Task<RaftNode> StartedAsync(int id, CancellationToken ct, bool elects = true, RaftPersistence? persistence = null)
    {
        var machine = new Numbers();
        var config = NewConfig(id);
        var node = new RaftNode(
            NullLogger<RaftNode>.Instance, config, persistence ?? NewPersistence(id), new Link(_network, id), machine, new ConfiguredVoterSet(_configuredVoters));
        await node.LoadAsync(ct);
        _machines[id] = machine;
        _network.Nodes[id] = node;
        await node.StartAsync(ct);
        if (elects && _configuredVoters is [var only] && only == id)
        {
            node.CampaignNow();
            await UntilAsync(() => node.IsLeader && node.IsCaughtUp, ct);
        }

        return node;
    }

    private async Task StopAsync(int id)
    {
        if (_network.Nodes.TryRemove(id, out var node))
            await node.DisposeAsync();
    }

    private async Task ProposeAsync(RaftNode leader, int count, CancellationToken ct)
    {
        for (var i = 0; i < count; i++)
        {
            var data = BitConverter.GetBytes(_machines[leader.NodeId].Applied.Count);
            var index = await leader.ProposeAsync(MetadataCommandType.ConfigChanged, data, ct);
            Assert.True(await leader.WaitForCommitOfAsync(index, data, Bound, ct), $"entry {index} did not commit");
        }
    }

    // The nodes' heartbeats go round meanwhile, and there is no one signal for a snapshot taken, a log cut and a leader heard.
    private static async Task UntilAsync(Func<bool> reached, CancellationToken ct)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(Bound);
        while (!reached())
            await Task.Delay(5, bounded.Token);
    }

    private RaftPersistence NewPersistence(int id) => new(NullLogger<RaftPersistence>.Instance, NewConfig(id));

    private ClusteringConfig NewConfig(int id) => new()
    {
        BrokerId = id,
        RaftElectionTimeoutMinMs = 600_000,
        RaftElectionTimeoutMaxMs = 600_001,
        RaftHeartbeatIntervalMs = 10,
        RaftIsolationTimeoutMs = 600_000,
        RaftPeerDiscoveryTimeoutSeconds = 0,
        RaftSnapshotEntries = _every,
        RaftSnapshotRetainedEntries = _retained,
        RaftDataDirectory = Path.Combine(_directory, id.ToString(CultureInfo.InvariantCulture)),
    };

    public async ValueTask DisposeAsync()
    {
        foreach (var id in _network.Nodes.Keys)
            await StopAsync(id);
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a file still held is not a failure */ }
    }

    // Applies numbers, one per entry, and keeps them in order.
    private sealed class Numbers : IRaftStateMachine
    {
        private readonly Lock _lock = new();
        private List<int> _applied = [];

        public IReadOnlyList<int> Applied
        {
            get { lock (_lock) return [.. _applied]; }
        }

        public int Restored { get; private set; }

        // Bytes that make its snapshots larger.
        public int Ballast { get; set; }

        public void Apply(RaftLogEntry entry)
        {
            if (entry.CommandType != MetadataCommandType.ConfigChanged)
                return;
            lock (_lock)
                _applied.Add(BitConverter.ToInt32(entry.Data));
        }

        public byte[] Snapshot(byte[]? before, IReadOnlyList<RaftLogEntry> entries)
        {
            var numbers = before is null ? [] : Read(before);
            numbers.AddRange(entries.Where(e => e.CommandType == MetadataCommandType.ConfigChanged).Select(e => BitConverter.ToInt32(e.Data)));
            return Write([.. numbers], Ballast);
        }

        public void Restore(byte[] snapshot)
        {
            lock (_lock)
                _applied = Read(snapshot);
            Restored++;
        }

        public static byte[] Write(int[] numbers, int ballast = 0)
        {
            var bytes = new byte[4 + (numbers.Length * 4) + ballast];
            BitConverter.TryWriteBytes(bytes, numbers.Length);
            Buffer.BlockCopy(numbers, 0, bytes, 4, numbers.Length * 4);
            return bytes;
        }

        private static List<int> Read(byte[] bytes) =>
            [.. Enumerable.Range(0, bytes.Length == 0 ? 0 : BitConverter.ToInt32(bytes)).Select(i => BitConverter.ToInt32(bytes, 4 + (i * 4)))];
    }

    private sealed class Network
    {
        private int _pieces;

        public ConcurrentDictionary<int, RaftNode> Nodes { get; } = new();

        public int Pieces => Volatile.Read(ref _pieces);

        public void CountPiece() => Interlocked.Increment(ref _pieces);

        public RaftNode Node(int id) => Nodes.TryGetValue(id, out var node) ? node : throw new RaftTransportException($"node {id} is not running");
    }

    private sealed class Link(Network network, int self) : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [.. new[] { 1, 2, 3 }.Where(id => id != self)];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(network.Nodes.ContainsKey(peerId));

        public async Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) =>
            await network.Node(peerId).HandlePreVoteAsync(request, ct);

        public async Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
            await network.Node(peerId).HandleRequestVoteAsync(request, ct);

        public async Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) =>
            await network.Node(peerId).HandleAppendEntriesAsync(request, ct);

        public async Task<InstallSnapshotResponse> SendInstallSnapshotAsync(int peerId, InstallSnapshotRequest request, CancellationToken ct)
        {
            network.CountPiece();
            return await network.Node(peerId).HandleInstallSnapshotAsync(request, ct);
        }
    }
}
