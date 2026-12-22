using System.Text.Json;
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
/// A broker that applies a topic's deletion from the metadata log lets go of what it holds of that topic, and of
/// nothing else: a restart reads the log from the front, past the deletion of every earlier topic of the same name.
/// </summary>
/// <remarks>Real files: what tells one topic's data from another's is kept beside the data.</remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class TopicDeletionThroughTheLogTests : IDisposable
{
    private const int Self = 1;
    private const string Topic = "orders";

    private static readonly TopicPartition Tp = new() { Topic = Topic, Partition = 0 };

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "surgewave-deletion-" + Guid.NewGuid().ToString("N"));
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;
    private readonly Guid _first = Guid.NewGuid();
    private readonly Guid _second = Guid.NewGuid();

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task TheReplicasStopAndTheirFilesGo()
    {
        await using var broker = new Broker(_dir);
        await broker.ApplyAsync(_ct, Created(_first), Created(Guid.NewGuid(), "invoices"));
        Assert.True(broker.Replicas.IsLeader(Tp));
        Assert.True(Directory.Exists(TopicDirectory));

        await broker.ApplyAsync(_ct, Deleted(_first));

        Assert.Null(broker.State.GetTopic(Topic));
        Assert.Null(broker.State.GetPartitionState(Tp));
        Assert.Null(broker.Replicas.GetReplica(Tp));
        Assert.Null(broker.Logs.GetTopicMetadata(Topic));
        Assert.False(Directory.Exists(TopicDirectory));
        Assert.NotNull(broker.State.GetTopic("invoices"));
        Assert.True(Directory.Exists(Path.Combine(_dir, "invoices")));
    }

    [Fact]
    public async Task ATopicCreatedAgainKeepsItsDataWhenTheLogIsReadFromTheFront()
    {
        // The first topic had three partitions and the second has one: nothing of the first is left on the second.
        RaftLogEntry[] log = [Created(_first, partitions: 3), Deleted(_first), Created(_second)];
        var data = Path.Combine(TopicDirectory, "partition-0", "data-of-the-second");
        await using (var broker = new Broker(_dir))
        {
            await broker.ApplyAsync(_ct, log);
            await File.WriteAllTextAsync(data, "kept", _ct);
        }

        // Applied one at a time, each carried out before the next: the worst case for the data on the disk.
        await using var again = new Broker(_dir);
        foreach (var entry in log)
            await again.ApplyAsync(_ct, entry);

        Assert.True(File.Exists(data));
        Assert.True(again.Replicas.IsLeader(Tp));
        Assert.Equal(_second, again.Logs.GetTopicMetadata(Topic)!.TopicId);
        Assert.Equal(1, again.Logs.GetTopicMetadata(Topic)!.PartitionCount);
        Assert.Equal(["partition-0"], Directory.GetDirectories(TopicDirectory).Select(Path.GetFileName));
    }

    [Fact]
    public async Task ABrokerThatWasDownForTheDeletionDoesNotServeTheOldDataUnderTheNewTopic()
    {
        var data = Path.Combine(TopicDirectory, "partition-0", "data-of-the-first");
        await using (var broker = new Broker(_dir))
        {
            await broker.ApplyAsync(_ct, Created(_first));
            await File.WriteAllTextAsync(data, "old", _ct);
        }

        await using var again = new Broker(_dir);
        await again.ApplyAsync(_ct, Created(_first), Deleted(_first), Created(_second));

        Assert.False(File.Exists(data));
        Assert.True(again.Replicas.IsLeader(Tp));
        Assert.Equal(_second, again.Logs.GetTopicMetadata(Topic)!.TopicId);
    }

    [Fact]
    public async Task ADeletionThatIsCommittedTwiceLeavesTheTopicCreatedInBetween()
    {
        await using var broker = new Broker(_dir);
        await broker.ApplyAsync(_ct, Created(_first), Deleted(_first), Created(_second), Deleted(_first));

        Assert.Equal(_second, broker.State.GetTopic(Topic)!.TopicId);
        Assert.True(broker.Replicas.IsLeader(Tp));
        Assert.True(Directory.Exists(TopicDirectory));
    }

    [Fact]
    public async Task ADecisionThatIsCommittedAfterTheDeletionDoesNotBringThePartitionBack()
    {
        await using var broker = new Broker(_dir);
        await broker.ApplyAsync(
            _ct, Created(_first), Deleted(_first),
            Entry(MetadataCommandType.IsrChanged, JsonSerializer.SerializeToUtf8Bytes(
                new IsrChangedCommand(Topic, 0, [Self]), ClusteringJsonContext.Default.IsrChangedCommand)),
            Entry(MetadataCommandType.LeaderChanged, JsonSerializer.SerializeToUtf8Bytes(
                new LeaderChangedCommand(Topic, 0, Self, 5), ClusteringJsonContext.Default.LeaderChangedCommand)));

        Assert.Null(broker.State.GetPartitionState(Tp));
        Assert.Null(broker.Replicas.GetReplica(Tp));
        Assert.False(Directory.Exists(TopicDirectory));
    }

    [Fact]
    public async Task ATransitionUnderWayAtTheDeletionDoesNotBringThePartitionBack()
    {
        await using var broker = new Broker(_dir);
        var underWay = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var written = new ManualResetEventSlim();
        using var deleted = new ManualResetEventSlim();
        using var decided = new ManualResetEventSlim();
        broker.Replicas.LeadershipChanged += (_, _) =>
        {
            // The first transition only: it writes the partition's state after the deletion was applied.
            if (!underWay.TrySetResult())
                return;
            deleted.Wait(_ct);
            broker.State.UpdatePartitionState(Tp, state => state.LeaderBrokerId = Self);
            written.Set();
            decided.Wait(_ct);
        };

        broker.Apply(Created(_first));
        await underWay.Task.WaitAsync(_ct);
        broker.Apply(Deleted(_first));
        deleted.Set();
        written.Wait(_ct);
        await broker.CarriedOutAsync(_ct, () =>
        {
            broker.Apply(Entry(MetadataCommandType.LeaderChanged, JsonSerializer.SerializeToUtf8Bytes(
                new LeaderChangedCommand(Topic, 0, Self, 5), ClusteringJsonContext.Default.LeaderChangedCommand)));
            decided.Set();
        });

        Assert.Null(broker.State.GetPartitionState(Tp));
        Assert.Null(broker.Replicas.GetReplica(Tp));
        Assert.False(Directory.Exists(TopicDirectory));
    }

    private string TopicDirectory => Path.Combine(_dir, Topic);

    private static RaftLogEntry Created(Guid id, string topic = Topic, int partitions = 1) => Entry(
        MetadataCommandType.TopicCreated,
        JsonSerializer.SerializeToUtf8Bytes(
            new TopicCreatedCommand(
                topic, id, partitions, 1, null,
                [.. Enumerable.Range(0, partitions).Select(p => new PartitionAssignment(p, [Self], 1, [Self], Self))]),
            ClusteringJsonContext.Default.TopicCreatedCommand));

    private static RaftLogEntry Deleted(Guid id) => Entry(
        MetadataCommandType.TopicDeleted,
        JsonSerializer.SerializeToUtf8Bytes(new TopicDeletedCommand(Topic, id), ClusteringJsonContext.Default.TopicDeletedCommand));

    private static RaftLogEntry Entry(MetadataCommandType type, byte[] data) => new() { Term = 1, Index = 1, CommandType = type, Data = data };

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

        public void Apply(RaftLogEntry entry) => _machine.Apply(entry);

        public async Task ApplyAsync(CancellationToken ct, params RaftLogEntry[] entries)
        {
            foreach (var entry in entries)
                _machine.Apply(entry);
            await _transitions.WhenCarriedOutAsync(ct);
        }

        public async Task CarriedOutAsync(CancellationToken ct, Action first)
        {
            first();
            await _transitions.WhenCarriedOutAsync(ct);
        }

        public async ValueTask DisposeAsync()
        {
            await _transitions.DisposeAsync();
            await Replicas.DisposeAsync();
            Logs.Dispose();
        }
    }
}
