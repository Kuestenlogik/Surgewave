using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Coordination.ShareGroups;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A share group's dead letter topic (KIP-1191, #193): a record a member rejects, or one delivered as often as the group
/// allows, is written there with where it came from and why, and is done for the group only after. Without it such a
/// record was archived, and nobody heard of it.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ShareGroupDeadLetterTests : IDisposable
{
    private const string Topic = "orders";
    private const string DeadLetterTopic = "dlq.orders";
    private const string Group = "g1";
    private static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(30);

    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-share-dlq-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _logManager;
    private readonly RecordBatchSerializer _serializer = new(NullLogger<RecordBatchSerializer>.Instance);
    private readonly FakeTimeProvider _time = new(DateTimeOffset.UnixEpoch.AddDays(20_000));
    private readonly InMemoryGroupConfigStore _groupConfigs = new();
    private readonly ShareStateStore _shareState = ShareStateStore.InMemory();
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public ShareGroupDeadLetterTests()
    {
        Directory.CreateDirectory(_dataDir);
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _logManager.CreateTopicAsync(Topic, partitionCount: 4).GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
    }

    [Fact]
    public async Task ARejectedRecordIsWrittenToTheDeadLetterTopicWithWhereItCameFromAndWhy()
    {
        await DeadLetterTopicAsync(partitions: 2);
        await ProduceAsync(partition: 3, "a", "b");
        var coordinator = Coordinator();
        await UseAsync(coordinator, DeadLetterTopic);

        await FetchAsync(coordinator, partition: 3);
        Assert.Equal(ShareGroupErrorStatus.None, await AcknowledgeAsync(coordinator, 1, type: 3, partition: 3));

        // Of partition 3, to partition 3 modulo 2. The record itself is not copied unless the group asks for it.
        var letter = Assert.Single(await LettersAsync(1, partition: 1));
        Assert.True(letter.Key.IsEmpty && letter.Value.IsEmpty);
        Assert.Equal(_time.GetUtcNow().ToUnixTimeMilliseconds(), letter.Timestamp);
        Assert.Equal(
        [
            ("__dlq.errors.topic", Topic), ("__dlq.errors.partition", "3"), ("__dlq.errors.offset", "1"), ("__dlq.errors.group", Group),
            ("__dlq.errors.delivery.count", "1"), ("__dlq.errors.message", "Offset rejected by client."),
        ], HeadersOf(letter));
    }

    [Fact]
    public async Task ARecordDeliveredAsOftenAsTheGroupAllowsGoesThereWithItsKeyAndValue()
    {
        await DeadLetterTopicAsync();
        await ProduceAsync(0, "a", "b");
        var coordinator = Coordinator();
        await UseAsync(coordinator, DeadLetterTopic, copy: true);
        await coordinator.SetShareGroupConfigAsync(Group, "share.delivery.count.limit", "2", _ct);

        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 2);
        await AcknowledgeAsync(coordinator, 1, type: 1);
        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 2);

        var letter = Assert.Single(await LettersAsync(1));
        Assert.Equal(("key-a", "a"), (Encoding.UTF8.GetString(letter.Key.Span), Encoding.UTF8.GetString(letter.Value.Span)));
        var headers = HeadersOf(letter).ToDictionary();
        Assert.Equal(("0", "2", "Offset delivery count exceeded the threshold."),
            (headers["__dlq.errors.offset"], headers["__dlq.errors.delivery.count"], headers["__dlq.errors.message"]));
        await StoredAsync(s => s is { StartOffset: 2, Batches.Count: 0 });
    }

    [Fact]
    public async Task ARecordWhoseLastLockRunsOutGoesThereWithoutAnotherFetch()
    {
        await DeadLetterTopicAsync();
        await ProduceAsync(0, "a");
        var coordinator = Coordinator();
        await UseAsync(coordinator, DeadLetterTopic);
        await coordinator.SetShareGroupConfigAsync(Group, "share.delivery.count.limit", "2", _ct);
        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 2);
        await FetchAsync(coordinator);

        // The member holds the record's last delivery and is gone.
        await coordinator.SweepStaleMembersAsync(_ct);
        Assert.Equal(0, _logManager.GetLog(Partition(DeadLetterTopic))!.HighWatermark);
        _time.Advance(LockDuration);
        await coordinator.SweepStaleMembersAsync(_ct);

        Assert.Single(await LettersAsync(1));
    }

    [Fact]
    public async Task ALeaderThatTakesOverWritesTheLettersTheLastOneDidNot()
    {
        await DeadLetterTopicAsync();
        await ProduceAsync(0, "a", "b");
        var stopped = Coordinator();
        var never = new Appender(_ => new TaskCompletionSource<ClusterRpcStatus>().Task);
        stopped.SetDeadLetterAppenders(new LedHere(), never, never);
        await UseAsync(stopped, DeadLetterTopic);
        await FetchAsync(stopped);
        await AcknowledgeAsync(stopped, 0, type: 3);
        await Until(() => never.Calls.Count == 1);

        // On its way, not archived: the start offset stays, and the record is not delivered again.
        var (_, stored) = await _shareState.ReadAsync(Key(), _ct);
        Assert.Equal(0, stored!.StartOffset);
        Assert.Equal(new ShareStateBatch(0, 0, ShareRecordState.Archiving, 1), stored.Batches[0]);

        var next = Coordinator();
        var fetched = await FetchAsync(next);

        Assert.Equal((1L, 1L), (fetched.AcquiredRecords.Single().FirstOffset, fetched.AcquiredRecords.Single().LastOffset));
        Assert.Equal("Offset rejected by client.", HeadersOf(Assert.Single(await LettersAsync(1))).ToDictionary()["__dlq.errors.message"]);
        await StoredAsync(s => s.StartOffset == 1);
    }

    [Fact]
    public async Task AFailedAppendIsTriedAgainAndGivenUpAfterFiveAttempts()
    {
        await DeadLetterTopicAsync();
        await ProduceAsync(0, "a");
        var coordinator = Coordinator();
        var refusing = new Appender(_ => Task.FromResult(ClusterRpcStatus.NotEnoughReplicas));
        coordinator.SetDeadLetterAppenders(new LedHere(), refusing, refusing);
        await UseAsync(coordinator, DeadLetterTopic);
        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 3);

        for (var attempt = 1; attempt < 5; attempt++)
        {
            await Until(() => refusing.Calls.Count == attempt);
            // The wait doubles from one second; it is set just after the attempt, so the clock moves until it ran out.
            await Until(() => { _time.Advance(TimeSpan.FromSeconds(1)); return refusing.Calls.Count > attempt; });
        }

        // Lost, and done: a record that stayed would hold the group's start offset for good.
        await StoredAsync(s => s.StartOffset == 1);
        Assert.Equal(5, refusing.Calls.Count);
    }

    [Fact]
    public async Task LettersForAPartitionLedElsewhereGoToItsLeader()
    {
        await DeadLetterTopicAsync();
        await ProduceAsync(0, "a");
        var coordinator = Coordinator();
        var local = new Appender(_ => Task.FromResult(ClusterRpcStatus.None));
        var remote = new Appender(_ => Task.FromResult(ClusterRpcStatus.None));
        coordinator.SetDeadLetterAppenders(new LedElsewhere(DeadLetterTopic), local, remote);
        await UseAsync(coordinator, DeadLetterTopic);
        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 3);

        await StoredAsync(s => s.StartOffset == 1);
        Assert.Empty(local.Calls);
        Assert.Equal(Partition(DeadLetterTopic), Assert.Single(remote.Calls));
    }

    [Theory]
    [InlineData("dlq.absent", false, false)] // no such topic, and the broker creates none
    [InlineData("orders-dead", true, true)] // its name does not begin with the broker's prefix
    [InlineData("dlq.closed", true, false)] // it does not take dead letters
    public async Task WhereTheTopicTakesNoLettersTheRecordIsArchivedWithoutOne(string name, bool create, bool enabled)
    {
        if (create)
            await _logManager.CreateTopicAsync(name, 1, config: enabled ? new() { ["errors.deadletterqueue.group.enable"] = "true" } : null, cancellationToken: _ct);
        await ProduceAsync(0, "a");
        var coordinator = Coordinator();
        await UseAsync(coordinator, name);

        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 3);

        await StoredAsync(s => s.StartOffset == 1);
        Assert.Equal(create, _logManager.GetTopicMetadata(name) is not null);
        Assert.Equal(0, _logManager.GetLog(Partition(name))?.HighWatermark ?? 0);
    }

    [Fact]
    public async Task AMissingTopicIsCreatedWhereTheBrokerAllowsIt()
    {
        await ProduceAsync(0, "a");
        var coordinator = Coordinator(new ShareGroupDefaults { DeadLetterAutoCreateTopics = true, DeadLetterTopicPartitions = 3 });
        await UseAsync(coordinator, DeadLetterTopic);

        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 3);

        Assert.Single(await LettersAsync(1));
        var created = _logManager.GetTopicMetadata(DeadLetterTopic)!;
        Assert.Equal((3, "true"), (created.PartitionCount, created.Config["errors.deadletterqueue.group.enable"]));
    }

    [Fact]
    public async Task LettersAreSplitToTheSizeTheTopicTakes()
    {
        await _logManager.CreateTopicAsync(DeadLetterTopic, 1, config: new() { ["errors.deadletterqueue.group.enable"] = "true", ["max.message.bytes"] = "1000" }, cancellationToken: _ct);
        await ProduceAsync(0, new string('x', 300), new string('y', 300), new string('z', 5000));
        var coordinator = Coordinator();
        await UseAsync(coordinator, DeadLetterTopic, copy: true);

        await FetchAsync(coordinator);
        await AcknowledgeAsync(coordinator, 0, type: 3, last: 2);

        var letters = await LettersAsync(3);
        // The last record does not fit even alone: it goes without its key and value.
        Assert.Equal([300, 300, 0], letters.Select(l => l.Value.Length));
        Assert.Equal(["0", "1", "2"], letters.Select(l => HeadersOf(l).ToDictionary()["__dlq.errors.offset"]));
        var batches = await _logManager.GetLog(Partition(DeadLetterTopic))!.ReadBatchesAsync(0, cancellationToken: _ct);
        Assert.All(batches, b => Assert.InRange(b.Length, 1, 1000));
        Assert.True(batches.Count > 1);
    }

    [Theory]
    [InlineData("errors.deadletterqueue.topic.name", "dlq.orders", true)]
    [InlineData("errors.deadletterqueue.topic.name", "", true)]
    [InlineData("errors.deadletterqueue.topic.name", "__consumer_offsets", false)]
    [InlineData("errors.deadletterqueue.topic.name", "dlq orders", false)]
    [InlineData("errors.deadletterqueue.copy.record.enable", "true", true)]
    [InlineData("errors.deadletterqueue.copy.record.enable", "yes", false)]
    public async Task TheGroupsConfigsTakeKafkasValues(string name, string value, bool taken) =>
        Assert.Equal(taken, await Coordinator().SetShareGroupConfigAsync(Group, name, value, _ct) is null);

    [Fact]
    public async Task AlteringTheOffsetsOfAGroupMovesItsEpochOn()
    {
        var coordinator = Coordinator();
        var joined = await coordinator.HeartbeatAsync(Heartbeat("", 0), _ct);
        await coordinator.HeartbeatAsync(Heartbeat(joined.MemberId!, -1), _ct);
        var before = Epoch(coordinator);

        var altered = await coordinator.AlterOffsetsAsync(new AlterShareOffsetsCommand
        {
            GroupId = Group,
            Topics = [new AlterShareOffsetsTopic { TopicName = Topic, Partitions = [new AlterShareOffsetsPartition(0, 2)] }],
        }, _ct);

        Assert.Equal(ShareGroupErrorStatus.None, altered.Status);
        Assert.Equal(before + 1, Epoch(coordinator));
    }

    private static ShareGroupHeartbeatCommand Heartbeat(string member, int epoch) =>
        new() { GroupId = Group, MemberId = member, MemberEpoch = epoch, ClientId = "c", SubscribedTopicNames = [Topic] };

    private static int Epoch(ShareGroupCoordinator coordinator) => coordinator.Describe([Group]).Single().GroupEpoch;

    private ShareGroupCoordinator Coordinator(ShareGroupDefaults? defaults = null) =>
        new(NullLogger<ShareGroupCoordinator>.Instance, _logManager, defaults: (defaults ?? new ShareGroupDefaults()) with { RecordLockDuration = LockDuration },
            timeProvider: _time, shareState: _shareState, groupConfigs: _groupConfigs);

    private Task DeadLetterTopicAsync(int partitions = 1) =>
        _logManager.CreateTopicAsync(DeadLetterTopic, partitions, config: new() { ["errors.deadletterqueue.group.enable"] = "true" }, cancellationToken: _ct);

    private async Task UseAsync(ShareGroupCoordinator coordinator, string topic, bool copy = false)
    {
        Assert.Null(await coordinator.SetShareGroupConfigAsync(Group, "errors.deadletterqueue.topic.name", topic, _ct));
        Assert.Null(await coordinator.SetShareGroupConfigAsync(Group, "errors.deadletterqueue.copy.record.enable", copy ? "true" : "false", _ct));
    }

    private static TopicPartition Partition(string topic, int partition = 0) => new() { Topic = topic, Partition = partition };

    private ShareStateKey Key() => new(Group, _logManager.GetTopicId(Topic), 0);

    private async Task ProduceAsync(int partition, params string[] values) =>
        await _logManager.AppendBatchAsync(Partition(Topic, partition), _serializer.SerializeMessages([.. values.Select((v, i) => new Message
        {
            Offset = i, Timestamp = 1, Key = Encoding.UTF8.GetBytes("key-" + v[..1]), Value = Encoding.UTF8.GetBytes(v), Headers = ReadOnlyMemory<byte>.Empty,
        })]), _ct);

    private async Task<ShareFetchPartitionResult> FetchAsync(ShareGroupCoordinator coordinator, int partition = 0)
    {
        var result = (await coordinator.ShareFetchAsync(new ShareFetchCommand
        {
            GroupId = Group, MemberId = "m1", MaxRecords = 100,
            Topics = [new ShareFetchTopic { TopicId = _logManager.GetTopicId(Topic), Partitions = [new ShareFetchPartition { PartitionIndex = partition, AcknowledgementBatches = [] }] }],
        }, _ct)).Responses.Single().Partitions.Single();
        Assert.Equal(ShareGroupErrorStatus.None, result.Status);
        return result;
    }

    private async Task<ShareGroupErrorStatus> AcknowledgeAsync(ShareGroupCoordinator coordinator, long offset, sbyte type, int partition = 0, long? last = null) =>
        (await coordinator.ShareAcknowledgeAsync(new ShareAcknowledgeCommand
        {
            GroupId = Group, MemberId = "m1",
            Topics = [new ShareAcknowledgeTopic { TopicId = _logManager.GetTopicId(Topic), Partitions = [new ShareAcknowledgePartition { PartitionIndex = partition, AcknowledgementBatches = [new ShareAcknowledgementBatch(offset, last ?? offset, [type])] }] }],
        }, _ct)).Responses.Single().Partitions.Single().Status;

    // The letters in the dead letter topic, once there are as many; they are written after the answer.
    private async Task<List<Message>> LettersAsync(int count, int partition = 0)
    {
        await Until(() => _logManager.GetLog(Partition(DeadLetterTopic, partition))?.HighWatermark >= count);
        return LogRecords.From(await _logManager.GetLog(Partition(DeadLetterTopic, partition))!.ReadBatchesAsync(0, cancellationToken: _ct), 0);
    }

    private async Task StoredAsync(Func<ShareStateSnapshot, bool> reached)
    {
        ShareStateSnapshot? last = null;
        for (var i = 0; i < 1000; i++)
        {
            (_, last) = await _shareState.ReadAsync(Key(), _ct);
            if (last is not null && reached(last))
                return;
            await Task.Delay(10, _ct);
        }
        Assert.Fail($"The stored state is still {last}");
    }

    private async Task Until(Func<bool> reached)
    {
        for (var i = 0; i < 1000 && !reached(); i++)
            await Task.Delay(10, _ct);
        Assert.True(reached());
    }

    private static List<(string Name, string Value)> HeadersOf(Message message)
    {
        var block = message.Headers.Span;
        var headers = new List<(string, string)>();
        var at = 4;
        for (var i = BinaryPrimitives.ReadInt32BigEndian(block); i > 0; i--)
            headers.Add((Text(block, ref at), Text(block, ref at)));
        return headers;

        static string Text(ReadOnlySpan<byte> block, ref int at)
        {
            var length = BinaryPrimitives.ReadInt32BigEndian(block[at..]);
            at += 4 + length;
            return Encoding.UTF8.GetString(block.Slice(at - length, length));
        }
    }

    private sealed class Appender(Func<TopicPartition, Task<ClusterRpcStatus>> append) : IDeadLetterAppender
    {
        public System.Collections.Concurrent.ConcurrentQueue<TopicPartition> Calls { get; } = new();

        public Task<ClusterRpcStatus> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
        {
            Calls.Enqueue(partition);
            return append(partition);
        }
    }

    private class LedHere : IPartitionLeadership
    {
        public virtual bool IsNotLedHere(TopicPartition partition) => false;

        public PartitionLeader? LeaderOf(TopicPartition partition) => null;

        public BrokerEndpoint? EndpointOf(int brokerId) => null;
    }

    private sealed class LedElsewhere(string topic) : LedHere
    {
        public override bool IsNotLedHere(TopicPartition partition) => partition.Topic == topic;
    }
}
