using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Testing.Chaos.Quorum;

/// <summary>How a <see cref="RaftChaosQuorum"/> is set up.</summary>
public sealed class RaftChaosOptions
{
    /// <summary>The nodes that vote when the quorum starts.</summary>
    public required IReadOnlyList<int> Voters { get; init; }

    /// <summary>Nodes that follow the log without a vote, and can be added to the voters.</summary>
    public IReadOnlyList<int> Observers { get; init; } = [];

    /// <summary>Where the nodes keep their logs, one directory per node below it.</summary>
    public required string DataDirectory { get; init; }

    /// <summary>How long a wait of the quorum's may take before it is given up with what the nodes say.</summary>
    public TimeSpan Bound { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>How long a proposal's proposer waits to hear that it is committed.</summary>
    public TimeSpan ProposalTimeout { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>Changes a node's configuration from what the quorum sets: short election timeouts and heartbeats.</summary>
    public Action<ClusteringConfig>? Configure { get; init; }

    /// <summary>Where the nodes log.</summary>
    public ILoggerFactory LoggerFactory { get; init; } = NullLoggerFactory.Instance;
}

/// <summary>
/// Raft nodes that reach each other in memory, through a <see cref="ChaosRaftTransport"/> each, with one
/// <see cref="ChaosEngine"/> for all of them: links are cut and mended, nodes crash and start again on what they
/// wrote, and everything the nodes do is recorded in <see cref="Observations"/> for <see cref="RaftSafetyChecker"/>.
/// </summary>
/// <remarks>
/// A node that crashes is disposed, which lets the writes under way reach its log: what a process loses when it is
/// killed between a write and its flush is not played here. Waits are on the quorum's signal that a node answered
/// or applied, never on time; <see cref="RaftChaosOptions.Bound"/> only ends a wait that is not reached.
/// </remarks>
public sealed class RaftChaosQuorum : IAsyncDisposable
{
    // What the load is written as: any kind the nodes hand to their state machine, which they do not with a no-op.
    private const MetadataCommandType LoadCommand = MetadataCommandType.ConfigChanged;

    private readonly RaftChaosOptions _options;
    private readonly int[] _ids;
    private readonly ConcurrentDictionary<int, RaftNode> _nodes = new();
    private readonly ConcurrentDictionary<int, int> _incarnations = new();
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _proposals;
    private bool _disposed;

    private RaftChaosQuorum(RaftChaosOptions options)
    {
        _options = options;
        _ids = [.. options.Voters.Concat(options.Observers).Distinct().Order()];
        Observations = new RaftObservations(options.Voters);
    }

    /// <summary>The faults of the quorum: a fault names the node it is on as its broker.</summary>
    public ChaosEngine Engine { get; } = new();

    /// <summary>What the nodes were seen to do.</summary>
    public RaftObservations Observations { get; }

    /// <summary>Every node, running or not.</summary>
    public IReadOnlyList<int> NodeIds => _ids;

    /// <summary>The nodes that are running.</summary>
    public IReadOnlyCollection<RaftNode> Running => [.. _nodes.Values];

    /// <summary>Starts the nodes of <paramref name="options"/>.</summary>
    public static async Task<RaftChaosQuorum> StartAsync(RaftChaosOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfZero(options.Voters.Count);

        var quorum = new RaftChaosQuorum(options);
        try
        {
            foreach (var id in quorum._ids)
                await quorum.RestartAsync(id, ct).ConfigureAwait(false);
            return quorum;
        }
        catch
        {
            await quorum.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The running node <paramref name="id"/>, or null while it is crashed.</summary>
    public RaftNode? Node(int id) => _nodes.GetValueOrDefault(id);

    /// <summary>Cuts <paramref name="id"/> off from every other node, in both directions, until the result is disposed.</summary>
    public NetworkPartitionScenario Isolate(int id) =>
        NetworkPartitionScenario.Create(Engine, id, _ids.Where(other => other != id));

    /// <summary>Cuts the link between <paramref name="a"/> and <paramref name="b"/>, in both directions.</summary>
    public NetworkPartitionScenario Cut(int a, int b) => NetworkPartitionScenario.Create(Engine, a, [b]);

    /// <summary>Mends every link.</summary>
    public void Heal()
    {
        Engine.DeactivateAll();
        Changed();
    }

    /// <summary>Stops the node <paramref name="id"/>: it answers nobody and sends nothing until it is started again.</summary>
    public async Task CrashAsync(int id)
    {
        if (_nodes.TryRemove(id, out var node))
            await node.DisposeAsync().ConfigureAwait(false);
        Changed();
    }

    /// <summary>Starts the node <paramref name="id"/> on what it wrote; nothing happens where it is running.</summary>
    public async Task RestartAsync(int id, CancellationToken ct = default)
    {
        if (_nodes.ContainsKey(id))
            return;

        var incarnation = _incarnations.AddOrUpdate(id, 1, static (_, last) => last + 1);
        var config = new ClusteringConfig
        {
            BrokerId = id,
            RaftElectionTimeoutMinMs = 100,
            RaftElectionTimeoutMaxMs = 200,
            RaftHeartbeatIntervalMs = 25,
            RaftIsolationTimeoutMs = 1000,
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = Path.Combine(_options.DataDirectory, id.ToString(CultureInfo.InvariantCulture)),
        };
        _options.Configure?.Invoke(config);

        Observations.RecordStarted(id);
        var node = new RaftNode(
            _options.LoggerFactory.CreateLogger<RaftNode>(),
            config,
            new RaftPersistence(_options.LoggerFactory.CreateLogger<RaftPersistence>(), config),
            new Wire(this, id, _options.LoggerFactory),
            new Recorder(this, id, incarnation),
            new ConfiguredVoterSet(_options.Voters));

        // Loaded before it can be reached: a node answers from what it persisted.
        await node.LoadAsync(ct).ConfigureAwait(false);
        _nodes[id] = node;
        await node.StartAsync(CancellationToken.None).ConfigureAwait(false);
        Changed();
    }

    /// <summary>
    /// Waits until <paramref name="reached"/> holds, asked again whenever a node answered or applied. Given up after
    /// <see cref="RaftChaosOptions.Bound"/> with a <see cref="TimeoutException"/> that says where the nodes are.
    /// </summary>
    public async Task UntilAsync(Func<bool> reached, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(reached);

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(_options.Bound);
        while (true)
        {
            var changed = Volatile.Read(ref _changed);
            if (reached())
                return;
            try
            {
                await changed.Task.WaitAsync(bounded.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException("Not reached: " + Describe());
            }
        }
    }

    /// <summary>The node that leads and is followed by a majority of the voters it goes by.</summary>
    public async Task<RaftNode> WaitForLeaderAsync(CancellationToken ct = default)
    {
        RaftNode? leader = null;
        await UntilAsync(() => (leader = EstablishedLeader()) is not null, ct).ConfigureAwait(false);
        return leader!;
    }

    /// <summary>
    /// Proposes one entry to the node that leads and waits for its commit. True where the proposer was told that it
    /// is committed, which is recorded; false where it was not, and the entry may be in the log or not.
    /// </summary>
    public async Task<bool> ProposeAsync(CancellationToken ct = default)
    {
        var leader = _nodes.Values.Where(n => n.IsLeader).MaxBy(n => n.CurrentTerm);
        if (leader is null)
            return false;

        var data = new byte[sizeof(long)];
        BinaryPrimitives.WriteInt64BigEndian(data, Interlocked.Increment(ref _proposals));

        try
        {
            var index = await leader.ProposeAsync(LoadCommand, data, ct).ConfigureAwait(false);
            if (index < 0 || !await leader.WaitForCommitOfAsync(index, data, _options.ProposalTimeout, ct).ConfigureAwait(false))
                return false;

            Observations.RecordAcknowledged(new AcknowledgedProposal(index, data));
            return true;
        }
        catch (ObjectDisposedException)
        {
            return false; // the leader crashed under the proposal
        }
    }

    /// <summary>
    /// Proposes entries one after another until the result is disposed: the load a fault is injected under.
    /// </summary>
    public RaftLoad StartLoad() => new(this);

    /// <summary>
    /// Asks the node that leads to add <paramref name="nodeId"/> to the voters. A change answered as done is recorded.
    /// </summary>
    public Task<VoterChangeResult> AddVoterAsync(int nodeId, TimeSpan timeout, CancellationToken ct = default) =>
        ChangeVoterAsync(new VoterChange(VoterChangeKind.Add, nodeId, Guid.Empty, [], timeout), ct);

    /// <summary>
    /// Asks the node that leads to remove <paramref name="nodeId"/> from the voters. A change answered as done is
    /// recorded.
    /// </summary>
    public Task<VoterChangeResult> RemoveVoterAsync(int nodeId, TimeSpan timeout, CancellationToken ct = default) =>
        ChangeVoterAsync(new VoterChange(VoterChangeKind.Remove, nodeId, Guid.Empty, [], timeout), ct);

    /// <summary>
    /// Makes <paramref name="change"/> at the node that leads; answered as <see cref="VoterChangeOutcome.NotLeader"/>
    /// where none does.
    /// </summary>
    public async Task<VoterChangeResult> ChangeVoterAsync(VoterChange change, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(change);

        var leader = _nodes.Values.Where(n => n.IsLeader).MaxBy(n => n.CurrentTerm);
        if (leader is null)
            return new VoterChangeResult(VoterChangeOutcome.NotLeader, "No node leads.", -1, -1);

        VoterChangeResult result;
        try
        {
            result = await leader.ChangeVoterAsync(change, ct).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return new VoterChangeResult(VoterChangeOutcome.NotLeader, "The leader crashed under the change.", -1, -1);
        }

        if (result.IsDone && change.AwaitCommit)
            Observations.RecordVoterChange(new AcknowledgedVoterChange(change.Kind, change.NodeId));
        return result;
    }

    /// <summary>
    /// Mends every link, starts every crashed node, and waits until a leader has committed an entry of its own that
    /// every node has applied: from there the nodes hold one log, which is what the checker reads.
    /// </summary>
    public async Task SettleAsync(CancellationToken ct = default)
    {
        Heal();
        foreach (var id in _ids)
            await RestartAsync(id, ct).ConfigureAwait(false);

        long index = -1;
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(_options.Bound);
        while (index < 0)
        {
            RaftNode leader;
            try
            {
                leader = await WaitForLeaderAsync(bounded.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException("No leader after every fault was healed: " + Describe());
            }

            var data = new byte[sizeof(long)];
            BinaryPrimitives.WriteInt64BigEndian(data, Interlocked.Increment(ref _proposals));
            var proposed = await leader.ProposeAsync(LoadCommand, data, ct).ConfigureAwait(false);
            if (proposed >= 0 && await leader.WaitForCommitOfAsync(proposed, data, _options.Bound, ct).ConfigureAwait(false))
            {
                Observations.RecordAcknowledged(new AcknowledgedProposal(proposed, data));
                index = proposed;
            }
        }

        await UntilAsync(() => _ids.All(id => Observations.LastApplied(id) >= index), ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;
        _disposed = true;

        Engine.DeactivateAll();
        foreach (var id in _ids)
        {
            if (_nodes.TryRemove(id, out var node))
                await node.DisposeAsync().ConfigureAwait(false);
        }
    }

    private RaftNode? EstablishedLeader()
    {
        foreach (var node in _nodes.Values.Where(n => n.IsLeader).OrderByDescending(n => n.CurrentTerm))
        {
            var voters = node.VotersOfLog?.Voters.Select(v => v.NodeId).ToList() ?? [.. _options.Voters];
            var following = voters.Count(id =>
                _nodes.TryGetValue(id, out var voter) && voter.LeaderId == node.NodeId && voter.CurrentTerm == node.CurrentTerm);
            if (following >= (voters.Count / 2) + 1)
                return node;
        }

        return null;
    }

    private string Describe() => string.Join("; ", _ids.Select(id => _nodes.TryGetValue(id, out var n)
        ? $"node {id} term {n.CurrentTerm} leader {n.LeaderId?.ToString(CultureInfo.InvariantCulture) ?? "-"}{(n.IsLeader ? " (leads)" : "")}"
          + $" log {n.LastLogIndex} committed {n.CommitIndex} applied {Observations.LastApplied(id)}"
          + $" voters {(n.VotersOfLog is { } v ? string.Join(",", v.Voters.Select(x => x.NodeId)) : "configured")}"
        : $"node {id} crashed"))
        + $"; faults {Engine.ActiveFaults.Count}";

    // Whatever a wait asks about may have changed.
    private void Changed() =>
        Interlocked.Exchange(ref _changed, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();

    private Task WhenChangedAsync(CancellationToken ct) => Volatile.Read(ref _changed).Task.WaitAsync(ct);

    /// <summary>Entries proposed one after another, until disposed.</summary>
    public sealed class RaftLoad : IAsyncDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _run;
        private int _acknowledged;

        internal RaftLoad(RaftChaosQuorum quorum)
        {
            _run = Task.Run(() => RunAsync(quorum, _stop.Token));
        }

        /// <summary>How many of the load's proposals were answered as committed.</summary>
        public int Acknowledged => Volatile.Read(ref _acknowledged);

        private async Task RunAsync(RaftChaosQuorum quorum, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    if (await quorum.ProposeAsync(ct).ConfigureAwait(false))
                        Interlocked.Increment(ref _acknowledged);
                    else
                        await quorum.WhenChangedAsync(ct).ConfigureAwait(false); // no leader took it: asked again when something moved
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // stopped
            }
        }

        /// <summary>Stops the load and waits for the proposal under way.</summary>
        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync().ConfigureAwait(false);
            await _run.ConfigureAwait(false);
            _stop.Dispose();
        }
    }

    // What a node hands to its state machine. A snapshot holds every entry it covers, so that a node that is given one
    // is seen to have applied them.
    private sealed class Recorder(RaftChaosQuorum quorum, int nodeId, int incarnation) : IRaftStateMachine
    {
        private long _last;

        public void Apply(RaftLogEntry entry)
        {
            _last = entry.Index;
            quorum.Observations.RecordApplied(new AppliedEntry(nodeId, incarnation, entry.Index, entry.Term, entry.CommandType, entry.Data));
            quorum.Changed();
        }

        public byte[] Snapshot(byte[]? before, IReadOnlyList<RaftLogEntry> entries)
        {
            using var written = new MemoryStream();
            written.Write(before ?? []);
            using var writer = new BinaryWriter(written);
            foreach (var entry in entries.Where(e => e.CommandType != MetadataCommandType.Noop))
            {
                writer.Write(entry.Index);
                writer.Write(entry.Term);
                writer.Write((int)entry.CommandType);
                writer.Write(entry.Data.Length);
                writer.Write(entry.Data);
            }

            writer.Flush();
            return written.ToArray();
        }

        public void Restore(byte[] snapshot)
        {
            using var reader = new BinaryReader(new MemoryStream(snapshot));
            while (reader.BaseStream.Position < snapshot.Length)
            {
                var (index, term, type) = (reader.ReadInt64(), reader.ReadInt32(), (MetadataCommandType)reader.ReadInt32());
                var data = reader.ReadBytes(reader.ReadInt32());
                if (index > _last)
                    Apply(new RaftLogEntry { Index = index, Term = term, CommandType = type, Data = data });
            }
        }
    }

    // A node's way to the others: what it claims is recorded, the faults are asked, and the call reaches the node
    // named if it runs.
    private sealed class Wire : IRaftTransport
    {
        private readonly RaftChaosQuorum _quorum;
        private readonly int _self;
        private readonly ChaosRaftTransport _chaos;

        public Wire(RaftChaosQuorum quorum, int self, ILoggerFactory loggerFactory)
        {
            _quorum = quorum;
            _self = self;
            _chaos = new ChaosRaftTransport(new Link(quorum, self), quorum.Engine, self, loggerFactory);
        }

        public IReadOnlyList<int> GetPeerIds() => [.. _quorum._ids.Where(id => id != _self)];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => _chaos.IsPeerReachableAsync(peerId, ct);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) =>
            SendAsync(() => _chaos.SendPreVoteAsync(peerId, request, ct));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
            SendAsync(() => _chaos.SendRequestVoteAsync(peerId, request, ct));

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
        {
            _quorum.Observations.RecordLeaderClaim(request.Term, request.LeaderId);
            return SendAsync(() => _chaos.SendAppendEntriesAsync(peerId, request, ct));
        }

        public Task<InstallSnapshotResponse> SendInstallSnapshotAsync(int peerId, InstallSnapshotRequest request, CancellationToken ct)
        {
            _quorum.Observations.RecordLeaderClaim(request.Term, request.LeaderId);
            return SendAsync(() => _chaos.SendInstallSnapshotAsync(peerId, request, ct));
        }

        private async Task<T> SendAsync<T>(Func<Task<T>> send)
        {
            try
            {
                return await send().ConfigureAwait(false);
            }
            finally
            {
                _quorum.Changed();
            }
        }
    }

    private sealed class Link(RaftChaosQuorum quorum, int self) : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [.. quorum._ids.Where(id => id != self)];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(quorum._nodes.ContainsKey(peerId));

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) =>
            Target(peerId).HandlePreVoteAsync(request, ct);

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
            Target(peerId).HandleRequestVoteAsync(request, ct);

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) =>
            Target(peerId).HandleAppendEntriesAsync(request, ct);

        public Task<InstallSnapshotResponse> SendInstallSnapshotAsync(int peerId, InstallSnapshotRequest request, CancellationToken ct) =>
            Target(peerId).HandleInstallSnapshotAsync(request, ct);

        // A crashed node sends nothing and is reached by nothing.
        private RaftNode Target(int peerId)
        {
            if (!quorum._nodes.ContainsKey(self))
                throw new IOException($"Node {self} is not running.");
            return quorum._nodes.TryGetValue(peerId, out var node)
                ? node
                : throw new IOException($"Node {peerId} is not running.");
        }
    }
}
