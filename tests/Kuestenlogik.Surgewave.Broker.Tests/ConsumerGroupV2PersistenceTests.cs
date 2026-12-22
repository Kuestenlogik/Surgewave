using Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;
using Kuestenlogik.Surgewave.Broker.Coordination;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A KIP-848 consumer group's state lives in its partition of <c>__consumer_offsets</c> (#219): the coordinator writes
/// the group's records there before it answers a heartbeat, and a coordinator that takes the partition over — another
/// broker, or this one after a restart — reads the group from them. It used to live in this broker's memory only, so a
/// coordinator that took a group over knew neither its members nor its epochs.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ConsumerGroupV2PersistenceTests : IDisposable
{
    private const int Partitions = 4;
    private const string TopicA = "v2-persist-topic";

    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-cg2-persist-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _logManager;
    private readonly RecordBatchSerializer _serializer = new(NullLogger<RecordBatchSerializer>.Instance);
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public ConsumerGroupV2PersistenceTests()
    {
        Directory.CreateDirectory(_dataDir);
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _logManager.CreateTopicAsync(TopicA, partitionCount: 4).GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
    }

    [Fact]
    public async Task ACoordinatorThatTakesThePartitionOverKnowsTheGroup()
    {
        var first = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, await StoreAsync());
        var joined = await JoinAsync(first, "persist-g", "c1");
        var second = await JoinAsync(first, "persist-g", "c2");

        // Another store over the same log: a broker that takes the partition over, or this one after a restart.
        var next = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, await StoreAsync());

        var group = Assert.Single(next.Describe(["persist-g"]));
        Assert.Equal(ConsumerGroupDescribeStatus.Ok, group.Status);
        Assert.Equal([joined.MemberId, second.MemberId], group.Members.Select(m => m.MemberId).Order(StringComparer.Ordinal));
        Assert.All(group.Members, m => Assert.Contains(TopicA, m.SubscribedTopicNames));
        Assert.Equal(second.MemberEpoch, group.GroupEpoch);

        // A member heartbeats on with the epoch it knew: the takeover kept it, so no fence.
        var again = await next.HeartbeatAsync(new ConsumerHeartbeatCommand
        {
            ClientId = "c1",
            GroupId = "persist-g",
            MemberId = joined.MemberId!,
            MemberEpoch = joined.MemberEpoch,
        }, _ct);
        Assert.NotEqual(ConsumerGroupFenceStatus.UnknownMember, again.Status);
    }

    [Fact]
    public async Task AMemberThatLeftIsGoneForTheNextCoordinatorToo()
    {
        var first = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, await StoreAsync());
        var staying = await JoinAsync(first, "leave-g", "c1");
        var leaving = await JoinAsync(first, "leave-g", "c2");
        await first.HeartbeatAsync(new ConsumerHeartbeatCommand
        {
            ClientId = "c2", GroupId = "leave-g", MemberId = leaving.MemberId!, MemberEpoch = -1,
        }, _ct);

        var next = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, await StoreAsync());

        Assert.Equal(staying.MemberId, Assert.Single(Assert.Single(next.Describe(["leave-g"])).Members).MemberId);
    }

    [Fact]
    public async Task ABrokerThatDoesNotLeadTheGroupsPartitionIsNotItsCoordinator()
    {
        // A store of a broker in a cluster that leads no partition of __consumer_offsets.
        var store = new OffsetStore(_logManager, _serializer, Partitions, NullLogger<OffsetStore>.Instance);
        var coordinator = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, store);

        var response = await JoinAsync(coordinator, "elsewhere-g", "c1");

        Assert.Equal(ConsumerGroupFenceStatus.NotCoordinator, response.Status);
    }

    [Fact]
    public async Task AGroupIsDeletedAndItsOffsetsAreSetOnlyWhileNobodyIsInIt()
    {
        const string group = "admin-g";
        var offsets = await StoreAsync();
        var groups = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, offsets);
        var admin = new ConsumerGroupCoordinator(NullLogger.Instance, offsets, _logManager, v2Coordinator: groups);
        var member = await JoinAsync(groups, group, "c1");

        Assert.Equal(ConsumerGroupErrorStatus.UnknownMember, await SetOffsetAsync());
        Assert.Equal(ConsumerGroupErrorStatus.NonEmptyGroup, await DeleteAsync());
        Assert.Equal(ConsumerGroupErrorStatus.GroupSubscribedToTopic, await DeleteOffsetAsync());

        await groups.HeartbeatAsync(new ConsumerHeartbeatCommand { ClientId = "c1", GroupId = group, MemberId = member.MemberId!, MemberEpoch = -1 }, _ct);
        Assert.Equal(ConsumerGroupErrorStatus.None, await SetOffsetAsync());
        Assert.Equal(7, offsets.GetCommittedOffset(group, TopicA, 0));
        Assert.Equal(ConsumerGroupErrorStatus.None, await DeleteOffsetAsync());
        Assert.Equal(ConsumerGroupErrorStatus.None, await DeleteAsync());

        Assert.Empty(groups.ListGroups(null));
        // Its records are gone too: the next coordinator does not find it.
        var next = new ConsumerGroupV2Coordinator(NullLogger<ConsumerGroupV2Coordinator>.Instance, _logManager, await StoreAsync());
        Assert.Equal(ConsumerGroupDescribeStatus.GroupNotFound, Assert.Single(next.Describe([group])).Status);

        async Task<ConsumerGroupErrorStatus> SetOffsetAsync() => (await admin.CommitOffsetsAsync(new OffsetCommitCommand
        {
            GroupId = group, MemberId = "", GenerationIdOrMemberEpoch = -1, UseTopicId = false,
            Topics = [new OffsetCommitTopic { Topic = TopicA, TopicId = Guid.Empty, Partitions = [new OffsetCommitPartition(0, 7)] }],
        }, _ct)).Topics[0].Partitions[0].Status;
        async Task<ConsumerGroupErrorStatus> DeleteAsync() => Assert.Single(await admin.DeleteGroupsAsync([group], _ct)).Status;
        async Task<ConsumerGroupErrorStatus> DeleteOffsetAsync() => (await admin.DeleteOffsetsAsync(
            new OffsetDeleteCommand { GroupId = group, Topics = [new OffsetDeleteTopic { Name = TopicA, Partitions = [0] }] }, _ct)).Topics[0].Partitions[0].Status;
    }

    private Task<ConsumerHeartbeatResult> JoinAsync(ConsumerGroupV2Coordinator coordinator, string group, string clientId) =>
        coordinator.HeartbeatAsync(new ConsumerHeartbeatCommand
        {
            ClientId = clientId,
            GroupId = group,
            MemberId = "",
            MemberEpoch = 0,
            SubscribedTopicNames = [TopicA],
            RebalanceTimeoutMs = 60_000,
        }, _ct);

    // A store that leads every partition of __consumer_offsets in this log, read from it afresh.
    private async Task<OffsetStore> StoreAsync()
    {
        var store = new OffsetStore(_logManager, _serializer, Partitions, NullLogger<OffsetStore>.Instance);
        await store.StartLocalAsync(_ct);
        return store;
    }
}
