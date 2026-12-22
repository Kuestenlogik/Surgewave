using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The snapshot of the metadata (#354) says what the entries it takes the place of say, wherever the log is cut, and
/// has the same consequences on a broker as the entries would have had.
/// </summary>
/// <remarks>Real files: what tells one topic's data from another's is kept beside the data.</remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class MetadataSnapshotTests : IDisposable
{
    private const int Self = 1;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "surgewave-metadata-snapshot-" + Guid.NewGuid().ToString("N"));
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;
    private long _index;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public void WhereverTheLogIsCut_TheSnapshotAndTheRestSayWhatTheWholeLogSays(int seed)
    {
        var log = History(seed, length: 120);
        var expected = NewMachine(out var whole, out var members);
        foreach (var entry in log)
            expected.Apply(entry);
        var state = Describe(whole, members);
        var inOne = expected.Snapshot(null, log);

        for (var cut = 0; cut <= log.Count; cut++)
        {
            var snapshot = cut == 0 ? null : expected.Snapshot(null, log[..cut]);

            // A snapshot made on the snapshot before it is the one made of all the entries.
            Assert.Equal(Encoding.UTF8.GetString(inOne), Encoding.UTF8.GetString(expected.Snapshot(snapshot, log[cut..])));

            // On a broker that starts from it, and on one that had come some way and is sent it.
            foreach (var before in new[] { 0, cut / 2, cut })
            {
                var machine = NewMachine(out var restored, out var known);
                foreach (var entry in log[..before])
                    machine.Apply(entry);
                if (snapshot is not null)
                    machine.Restore(snapshot);
                foreach (var entry in log[cut..])
                    machine.Apply(entry);
                Assert.True(state == Describe(restored, known), $"cut at {cut}, sent to a broker at {before}:\n{state}\n---\n{Describe(restored, known)}");
            }
        }
    }

    [Fact]
    public void AMoveUnderWayIsPartOfTheSnapshot()
    {
        var machine = NewMachine(out var state, out _);
        machine.Restore(machine.Snapshot(null,
        [
            Created("orders", Guid.NewGuid(), [Self]),
            Entry(MetadataCommandType.PartitionAssigned,
                new PartitionAssignedCommand("orders", 0, [7, Self], 1, Adding: [7], Removing: [Self]), ClusteringJsonContext.Default.PartitionAssignedCommand),
        ]));

        var move = Assert.Single(state.PartitionsInReassignment());
        Assert.Equal([7], move.Adding);
        Assert.Equal([Self], move.Removing);
        Assert.Equal([7], move.Target);
    }

    [Fact]
    public void ASnapshotThatCannotBeReadIsNotTakenForAnEmptyOne()
    {
        var machine = NewMachine(out _, out _);
        Assert.Throws<InvalidDataException>(() => machine.Restore("{ torn"u8.ToArray()));
        Assert.Throws<InvalidDataException>(() => machine.Restore("null"u8.ToArray()));
    }

    [Fact]
    public async Task ABrokerThatIsSentASnapshotTakesOverWhatIsItsOwn_AndLetsGoOfTheRest()
    {
        Guid kept = Guid.NewGuid(), gone = Guid.NewGuid(), first = Guid.NewGuid(), second = Guid.NewGuid(), added = Guid.NewGuid();
        await using var broker = new Broker(_dir);
        RaftLogEntry[] seen =
            [Created("kept", kept, [Self, 2], [2, Self]), Created("gone", gone, [Self]), Created("again", first, [Self])];
        await broker.ApplyAsync(_ct, seen);
        var old = Path.Combine(_dir, "again", "partition-0", "data-of-the-first");
        await File.WriteAllTextAsync(old, "old", _ct);

        // While it was away: a topic deleted, one deleted and created again, one new, a leader elected, a replica moved.
        await broker.RestoreAsync(_ct,
        [
            .. seen,
            Deleted("gone", gone),
            Deleted("again", first),
            Created("again", second, [Self]),
            Created("new", added, [Self]),
            Entry(MetadataCommandType.LeaderChanged, new LeaderChangedCommand("kept", 0, 2, 2), ClusteringJsonContext.Default.LeaderChangedCommand),
            Entry(MetadataCommandType.PartitionAssigned,
                new PartitionAssignedCommand("kept", 1, [2], 1, Adding: [], Removing: []), ClusteringJsonContext.Default.PartitionAssignedCommand),
        ]);

        Assert.Null(broker.State.GetTopic("gone"));
        Assert.False(Directory.Exists(Path.Combine(_dir, "gone")));
        Assert.Null(broker.Replicas.GetReplica(Partition("gone")));

        Assert.False(File.Exists(old));
        Assert.True(broker.Replicas.IsLeader(Partition("again")));
        Assert.Equal(second, broker.Logs.GetTopicMetadata("again")!.TopicId);
        Assert.True(broker.Replicas.IsLeader(Partition("new")));

        Assert.False(broker.Replicas.IsLeader(Partition("kept")));
        Assert.NotNull(broker.Replicas.GetReplica(Partition("kept")));
        Assert.Null(broker.Replicas.GetReplica(Partition("kept", 1)));
        await broker.DeleteRetiredAsync(_ct);
        Assert.True(broker.Logs.HoldsLogOf(Partition("kept")));
        Assert.False(broker.Logs.HoldsLogOf(Partition("kept", 1)));
    }

    /// <summary>It starts on the snapshot alone, with nothing in memory that says what its disk holds.</summary>
    [Fact]
    public async Task ABrokerThatWasDownLetsGoOfWhatTheSnapshotSaysIsGone()
    {
        Guid kept = Guid.NewGuid(), gone = Guid.NewGuid(), first = Guid.NewGuid(), second = Guid.NewGuid();
        RaftLogEntry[] seen =
            [Created("kept", kept, [Self, 2], [2, Self]), Created("gone", gone, [Self]), Created("again", first, [Self])];
        var old = Path.Combine(_dir, "again", "partition-0", "data-of-the-first");
        var own = Path.Combine(_dir, "kept", "partition-0", "data-of-its-own");
        await using (var broker = new Broker(_dir))
        {
            await broker.ApplyAsync(_ct, seen);
            await File.WriteAllTextAsync(old, "old", _ct);
            await File.WriteAllTextAsync(own, "own", _ct);
        }

        await using var again = new Broker(_dir);
        await again.RestoreAsync(_ct,
        [
            .. seen, Deleted("gone", gone), Deleted("again", first), Created("again", second, [Self]),
            Entry(MetadataCommandType.PartitionAssigned,
                new PartitionAssignedCommand("kept", 1, [2], 1, Adding: [], Removing: []), ClusteringJsonContext.Default.PartitionAssignedCommand),
        ]);

        Assert.False(Directory.Exists(Path.Combine(_dir, "gone")));
        Assert.False(File.Exists(old));
        Assert.True(again.Replicas.IsLeader(Partition("again")));
        await again.DeleteRetiredAsync(_ct);
        Assert.True(File.Exists(own));
        Assert.False(again.Logs.HoldsLogOf(Partition("kept", 1)));
    }

    private static TopicPartition Partition(string topic, int partition = 0) => new() { Topic = topic, Partition = partition };

    private static MetadataStateMachine NewMachine(out ClusterState state, out ClusterMembershipService membership)
    {
        state = new ClusterState();
        membership = TestRaftNode.NewMembership(new ClusteringConfig { BrokerId = Self }, state);
        return new MetadataStateMachine(NullLogger<MetadataStateMachine>.Instance, state, membership);
    }

    // All that the log decides about the cluster.
    private static string Describe(ClusterState state, ClusterMembershipService membership)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture, $"cluster {state.ClusterId}\n");
        foreach (var b in state.Brokers.Values.OrderBy(b => b.BrokerId))
        {
            text.Append(CultureInfo.InvariantCulture,
                $"broker {b.BrokerId} {b.Host}:{b.Port} {b.Rack} {b.ReplicationPort} {b.InterBrokerProtocol} {b.DirectoryId} {string.Join(';', b.Listeners ?? [])}\n");
        }

        foreach (var registration in membership.Registrations())
            text.Append(CultureInfo.InvariantCulture, $"registration {registration}\n");

        foreach (var t in state.Topics.Values.OrderBy(t => t.Name, StringComparer.Ordinal))
        {
            text.Append(CultureInfo.InvariantCulture,
                $"topic {t.Name} {t.TopicId} {t.PartitionCount} {t.ReplicationFactor} {t.CreatedAt:O} {string.Join(';', t.Config.OrderBy(c => c.Key, StringComparer.Ordinal))}\n");
        }

        foreach (var (tp, p) in state.PartitionStates.OrderBy(p => p.Key.Topic, StringComparer.Ordinal).ThenBy(p => p.Key.Partition))
        {
            text.Append(CultureInfo.InvariantCulture,
                $"partition {tp.Topic}-{tp.Partition} {p.LeaderBrokerId}@{p.LeaderEpoch} [{string.Join(',', p.Replicas)}] isr [{string.Join(',', p.Isr)}] min {p.MinInSyncReplicas} +[{string.Join(',', p.AddingReplicas)}] -[{string.Join(',', p.RemovingReplicas)}]\n");
        }

        foreach (var (group, configs) in state.GroupConfigs.Where(g => g.Value.Count > 0).OrderBy(g => g.Key, StringComparer.Ordinal))
            text.Append(CultureInfo.InvariantCulture, $"group {group} {string.Join(';', configs.OrderBy(c => c.Key, StringComparer.Ordinal))}\n");
        return text.ToString();
    }

    private RaftLogEntry Entry<T>(MetadataCommandType type, T command, JsonTypeInfo<T> json) => new()
    {
        Term = 1,
        Index = ++_index,
        CommandType = type,
        Data = JsonSerializer.SerializeToUtf8Bytes(command, json),
    };

    private RaftLogEntry Created(string topic, Guid id, params int[][] replicas) => Entry(
        MetadataCommandType.TopicCreated,
        new TopicCreatedCommand(
            topic, id, replicas.Length, (short)replicas[0].Length, new() { ["retention.ms"] = "1000" },
            [.. replicas.Select((r, p) => new PartitionAssignment(p, [.. r], 1, [.. r], r[0]))]),
        ClusteringJsonContext.Default.TopicCreatedCommand);

    private RaftLogEntry Deleted(string topic, Guid id) =>
        Entry(MetadataCommandType.TopicDeleted, new TopicDeletedCommand(topic, id), ClusteringJsonContext.Default.TopicDeletedCommand);

    // Every command, on few enough names that they meet: topics that are deleted and created again, decisions about
    // topics that are gone, brokers that come and go.
    private List<RaftLogEntry> History(int seed, int length)
    {
        var random = new Random(seed);
        var json = ClusteringJsonContext.Default;
        Dictionary<string, Guid> topics = [];
        Dictionary<int, long> epochs = [];
        List<RaftLogEntry> log = [Entry(MetadataCommandType.ClusterIdSet, new ClusterIdSetCommand("a-cluster-id-of-22-char"), json.ClusterIdSetCommand)];
        while (log.Count < length)
        {
            var topic = "topic-" + random.Next(3);
            var broker = random.Next(1, 5);
            var partition = random.Next(3);
            int[] replicas = [.. Enumerable.Range(1, 4).OrderBy(_ => random.Next()).Take(3)];
            var id = topics.GetValueOrDefault(topic);
            log.Add(random.Next(13) switch
            {
                0 or 1 when id == Guid.Empty => Created(topic, topics[topic] = NewId(random), replicas, [broker]),
                2 when random.Next(2) == 0 && topics.Remove(topic) => Deleted(topic, id),
                3 => Registered(broker),
                4 when random.Next(2) == 0 && epochs.Remove(broker) =>
                    Entry(MetadataCommandType.BrokerRemoved, new BrokerRemovedCommand(broker), json.BrokerRemovedCommand),
                5 => Entry(MetadataCommandType.BrokerFenceChanged,
                    new BrokerFenceChangedCommand(broker, epochs.GetValueOrDefault(broker), random.Next(2) == 0), json.BrokerFenceChangedCommand),
                6 => Entry(MetadataCommandType.LeaderChanged,
                    new LeaderChangedCommand(topic, partition, random.Next(4) == 0 ? -1 : broker, random.Next(9), random.Next(3) == 0 ? [broker] : null),
                    json.LeaderChangedCommand),
                7 => Entry(MetadataCommandType.IsrChanged, new IsrChangedCommand(topic, partition, [.. replicas.Take(2)]), json.IsrChangedCommand),
                8 => Entry(MetadataCommandType.ConfigChanged,
                    new ConfigChangedCommand(topic, new() { ["config-" + partition] = broker.ToString() }, ["config-" + ((partition + 1) % 3)]),
                    json.ConfigChangedCommand),
                9 => Entry(MetadataCommandType.GroupConfigChanged,
                    new GroupConfigChangedCommand("group-" + partition, "config-" + broker, random.Next(3) == 0 ? null : topic), json.GroupConfigChangedCommand),
                10 when id != Guid.Empty => Entry(MetadataCommandType.PartitionsAdded,
                    new PartitionsAddedCommand(topic, 3, [new PartitionAssignment(2, [.. replicas], 1, [.. replicas], replicas[0])]),
                    json.PartitionsAddedCommand),
                11 when id != Guid.Empty => Entry(MetadataCommandType.PartitionAssigned,
                    new PartitionAssignedCommand(topic, 0, [1, 2, 3, 4], 1, Adding: [broker], Removing: [(broker % 4) + 1]), json.PartitionAssignedCommand),
                _ => new RaftLogEntry { Term = 1, Index = ++_index, CommandType = MetadataCommandType.Noop, Data = [] },
            });
        }

        return log;

        RaftLogEntry Registered(int broker)
        {
            var entry = Entry(MetadataCommandType.BrokerRegistered,
                new BrokerRegisteredCommand(
                    broker, "host-" + random.Next(3), 9000 + random.Next(9), random.Next(2) == 0 ? null : "rack", NewId(random), 1,
                    random.Next(2) == 0 ? 0 : 9500, NewId(random), random.Next(2) == 0 ? null : [new ListenerSpec("IN", "inner", 9093, 0)]),
                json.BrokerRegisteredCommand);
            epochs[broker] = entry.Index;
            return entry;
        }
    }

    private static Guid NewId(Random random)
    {
        var bytes = new byte[16];
        random.NextBytes(bytes);
        return new Guid(bytes);
    }

    // The metadata side of one broker over a data directory; a second one over the same directory is its restart.
    private sealed class Broker : IAsyncDisposable
    {
        private readonly ReplicationTransitionQueue _transitions;
        private readonly MetadataStateMachine _machine;

        public Broker(string dataDirectory)
        {
            var config = new ClusteringConfig { BrokerId = Self, Host = "localhost", Port = 9092 };
            Logs = new LogManager(dataDirectory, FileLogSegmentFactory.Create(useMmap: false), persistTopicsToFile: false);
            Replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, State, Logs, config, new TcpPeerTransport());
            _transitions = new ReplicationTransitionQueue(Replicas, Self, NullLogger<ReplicationTransitionQueue>.Instance);
            _machine = new MetadataStateMachine(
                NullLogger<MetadataStateMachine>.Instance, State, TestRaftNode.NewMembership(config, State), _transitions);
        }

        public ClusterState State { get; } = new();

        public LogManager Logs { get; }

        public ReplicaManager Replicas { get; }

        public async Task ApplyAsync(CancellationToken ct, params RaftLogEntry[] entries)
        {
            foreach (var entry in entries)
                _machine.Apply(entry);
            await _transitions.WhenCarriedOutAsync(ct);
        }

        public async Task RestoreAsync(CancellationToken ct, params RaftLogEntry[] entries)
        {
            _machine.Restore(_machine.Snapshot(null, entries));
            await _transitions.WhenCarriedOutAsync(ct);
        }

        public Task DeleteRetiredAsync(CancellationToken ct)
        {
            Replicas.RetiredLogDelay = TimeSpan.Zero;
            return Replicas.DeleteRetiredLogsAsync(ct);
        }

        public async ValueTask DisposeAsync()
        {
            await _transitions.DisposeAsync();
            await Replicas.DisposeAsync();
            Logs.Dispose();
        }
    }
}
