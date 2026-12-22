using Kuestenlogik.Surgewave.Broker.GroupOffsets;
using Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Unit tests for the KIP-848 <see cref="ConsumerGroupV2Coordinator"/>. Each test isolates
/// a single coordinator with an in-memory <see cref="LogManager"/> backing it; topics are
/// created up-front so the assignor can resolve partition counts.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ConsumerGroupV2CoordinatorTests : IDisposable
{
    private readonly string _dataDir;
    private readonly LogManager _logManager;
    private readonly ConsumerGroupV2Coordinator _coordinator;
    private readonly Guid _topicAId;
    private readonly Guid _topicBId;

    private const string TopicA = "v2-topic-a";
    private const string TopicB = "v2-topic-b";

    public ConsumerGroupV2CoordinatorTests()
    {
        _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-cg2-tests-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_dataDir);

        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);

        var topicA = _logManager.CreateTopicAsync(TopicA, partitionCount: 6).GetAwaiter().GetResult();
        var topicB = _logManager.CreateTopicAsync(TopicB, partitionCount: 4).GetAwaiter().GetResult();
        _topicAId = topicA.TopicId;
        _topicBId = topicB.TopicId;

        _coordinator = new ConsumerGroupV2Coordinator(
            NullLogger<ConsumerGroupV2Coordinator>.Instance,
            _logManager);
    }

    public void Dispose()
    {
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task Heartbeat_RebalanceTimeoutMs_OnlyShrinksAfterInit()
    {
        // First heartbeat seeds the rebalance timeout to 60s.
        var first = await SendHeartbeatAsync("kip955-g", "c1", [TopicA], rebalanceTimeoutMs: 60_000);
        Assert.Equal(ConsumerGroupFenceStatus.Ok, first.Status);

        // Larger timeout from a later heartbeat must NOT raise the group's value back up.
        await SendHeartbeatAsync("kip955-g", "c2", [TopicA], rebalanceTimeoutMs: 90_000);

        // Smaller timeout shrinks it.
        await SendHeartbeatAsync("kip955-g", "c3", [TopicA], rebalanceTimeoutMs: 30_000);

        var groups = typeof(ConsumerGroupV2Coordinator)
            .GetField("_groups", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .GetValue(_coordinator)!;
        var indexer = groups.GetType().GetProperty("Item", new[] { typeof(string) })!;
        var group = indexer.GetValue(groups, ["kip955-g"])!;
        var rebalanceTimeoutProp = group.GetType().GetProperty("RebalanceTimeoutMs")!;
        var timeout = (int)rebalanceTimeoutProp.GetValue(group)!;

        Assert.Equal(30_000, timeout); // Latched to the smallest value seen.
    }

    [Fact]
    public async Task Heartbeat_FirstMember_GetsAllPartitionsOfSubscribedTopic()
    {
        var resp = await SendHeartbeatAsync(group: "g1", clientId: "c1", subscribed: [TopicA]);

        Assert.Equal(ConsumerGroupFenceStatus.Ok, resp.Status);
        Assert.NotEmpty(resp.Assignment);
        var assignment = Assert.Single(resp.Assignment);
        Assert.Equal(_topicAId, assignment.TopicId);
        Assert.Equal(new[] { 0, 1, 2, 3, 4, 5 }, assignment.Partitions);
    }

    [Fact]
    public async Task Heartbeat_SecondMember_TargetSplitButReconciliationWithholdsConflictingPartitions()
    {
        var first = await SendHeartbeatAsync("g2", "c1", [TopicA]);

        // Member 1 reports it owns the full range it was just told to take.
        var ownedByFirst = first.Assignment
            .Select(t => new ConsumerTopicPartitions(t.TopicId, t.Partitions))
            .ToList();
        await SendHeartbeatAsync("g2", "c1", subscribed: null, memberId: first.MemberId, memberEpoch: first.MemberEpoch, owned: ownedByFirst);

        // Second member joins.
        var second = await SendHeartbeatAsync("g2", "c2", [TopicA]);

        // Range over 6 partitions split between two members → 0..2 vs 3..5. Member 2 has
        // not been advertised any partitions yet because member 1 still owns them. KIP-848
        // models this as an absent (empty) assignment in the response.
        Assert.Empty(second.Assignment);
    }

    [Fact]
    public async Task Heartbeat_SecondMember_AfterFirstRevokes_GetsItsRangeShare()
    {
        var first = await SendHeartbeatAsync("g3", "c1", [TopicA]);
        var firstId = first.MemberId;

        // Member 1 acks its full assignment.
        await SendHeartbeatAsync("g3", "c1", subscribed: null, memberId: firstId, memberEpoch: first.MemberEpoch,
            owned: AssignmentToOwned(first.Assignment));

        // Member 2 joins → triggers rebalance.
        var second = await SendHeartbeatAsync("g3", "c2", [TopicA]);

        // Member 1 returns and now reports a reduced ownership (it has revoked partitions 3..5).
        var refetched = await SendHeartbeatAsync("g3", "c1", subscribed: null, memberId: firstId,
            memberEpoch: first.MemberEpoch,
            owned: [new ConsumerTopicPartitions(_topicAId, [0, 1, 2])]);

        // Now member 2 should see its target.
        var second2 = await SendHeartbeatAsync("g3", "c2", subscribed: null, memberId: second.MemberId,
            memberEpoch: second.MemberEpoch,
            owned: []);

        Assert.NotEmpty(second2.Assignment);
        var assignment = Assert.Single(second2.Assignment);
        Assert.Equal(_topicAId, assignment.TopicId);
        Assert.Equal(new[] { 3, 4, 5 }, assignment.Partitions);
        Assert.Equal(new[] { 0, 1, 2 }, refetched.Assignment[0].Partitions);
    }

    [Fact]
    public async Task Heartbeat_LeaveRequest_RemovesMemberAndRebalances()
    {
        var first = await SendHeartbeatAsync("g4", "c1", [TopicA]);
        await SendHeartbeatAsync("g4", "c1", subscribed: null, memberId: first.MemberId, memberEpoch: first.MemberEpoch,
            owned: AssignmentToOwned(first.Assignment));

        var second = await SendHeartbeatAsync("g4", "c2", [TopicA]);

        // Member 1 leaves (epoch -1).
        var leaveResp = await _coordinator.HeartbeatAsync(new ConsumerHeartbeatCommand
        {
            ClientId = "c1",
            GroupId = "g4",
            MemberId = first.MemberId,
            MemberEpoch = -1,
            SubscribedTopicNames = null,
        }, TestContext.Current.CancellationToken);
        Assert.Equal(-1, leaveResp.MemberEpoch);

        // Member 2's next heartbeat should now see the full topic.
        var second2 = await SendHeartbeatAsync("g4", "c2", subscribed: null, memberId: second.MemberId,
            memberEpoch: second.MemberEpoch, owned: []);

        Assert.NotEmpty(second2.Assignment);
        var assignment = Assert.Single(second2.Assignment);
        Assert.Equal(new[] { 0, 1, 2, 3, 4, 5 }, assignment.Partitions);
    }

    [Fact]
    public async Task Heartbeat_ServerAssignorRoundRobin_DistributesAcrossTopics()
    {
        var first = await SendHeartbeatAsync("g5", "c1", [TopicA, TopicB], serverAssignor: "roundrobin");
        var firstId = first.MemberId;
        await SendHeartbeatAsync("g5", "c1", subscribed: null, memberId: firstId, memberEpoch: first.MemberEpoch,
            owned: AssignmentToOwned(first.Assignment));

        var second = await SendHeartbeatAsync("g5", "c2", [TopicA, TopicB], serverAssignor: "roundrobin");

        // Assignor switch may bump an epoch; verify by describing.
        var describe = _coordinator.Describe(["g5"]);

        var group = Assert.Single(describe);
        Assert.Equal("roundrobin", group.AssignorName);
        Assert.Equal(2, group.Members.Count);
    }

    [Fact]
    public async Task Heartbeat_UnknownServerAssignor_IsRefused()
    {
        // Was Heartbeat_UnknownServerAssignor_KeepsRangeAsDefault, which pinned the substitution as
        // if it were the contract. It is not (#127): a client that asked for a specific assignor and
        // silently got another keeps its own expectations about which partitions move on a
        // rebalance, so the mismatch surfaces as unexplained reassignment instead of an error.
        var first = await SendHeartbeatAsync("g6", "c1", [TopicA], serverAssignor: "does-not-exist");

        Assert.Equal(ConsumerGroupFenceStatus.UnsupportedAssignor, first.Status);
        Assert.Empty(first.Assignment);

        // And nothing was assigned behind the client's back.
        var group = Assert.Single(_coordinator.Describe(["g6"]));
        Assert.Equal("range", group.AssignorName); // untouched default, not the requested name
        Assert.Empty(group.Members);
    }

    [Fact]
    public async Task ListGroups_ListsEachGroupAsAConsumerGroupWithItsState()
    {
        await SendHeartbeatAsync("list-a", "c1", [TopicA]);
        await SendHeartbeatAsync("list-b", "c1", [TopicB]);

        var all = _coordinator.ListGroups(statesFilter: null);

        Assert.Equal(["list-a", "list-b"], all.Select(g => g.GroupId).Order());
        Assert.All(all, g =>
        {
            Assert.Equal("consumer", g.GroupType);
            Assert.Equal("consumer", g.ProtocolType);
        });
        Assert.Empty(_coordinator.ListGroups(["Dead"]));
    }

    [Fact]
    public async Task Describe_ReflectsReconcilingAndStableStates()
    {
        var first = await SendHeartbeatAsync("g7", "c1", [TopicA]);
        await SendHeartbeatAsync("g7", "c1", subscribed: null, memberId: first.MemberId, memberEpoch: first.MemberEpoch,
            owned: AssignmentToOwned(first.Assignment));

        // After only first member's full ack, the group is stable.
        var stable = Describe("g7");
        Assert.Equal(ConsumerGroupPhase.Stable, stable.Members.Count == 0 ? ConsumerGroupPhase.Empty : stable.Phase);

        // Add a second member — group becomes Reconciling because member 1 still owns its partitions.
        await SendHeartbeatAsync("g7", "c2", [TopicA]);
        var reconciling = Describe("g7");
        Assert.Equal(ConsumerGroupPhase.Reconciling, reconciling.Phase);
    }

    [Fact]
    public async Task Heartbeat_TopicGainsPartitions_TheGroupIsAssignedThem()
    {
        var first = await SendHeartbeatAsync("g-grow", "c1", [TopicB]);
        var owned = AssignmentToOwned(first.Assignment);
        var same = await SendHeartbeatAsync("g-grow", "c1", null, first.MemberId, first.MemberEpoch, owned);
        Assert.Equal(first.MemberEpoch, same.MemberEpoch);

        Assert.True(_logManager.AddPartitions(TopicB, 6));
        var grown = await SendHeartbeatAsync("g-grow", "c1", null, first.MemberId, same.MemberEpoch, owned);

        Assert.True(grown.MemberEpoch > same.MemberEpoch);
        Assert.Equal([0, 1, 2, 3, 4, 5], Assert.Single(grown.Assignment).Partitions.Order());
    }

    [Fact]
    public async Task Heartbeat_SubscribedTopicIsCreatedLater_TheGroupIsAssignedIt()
    {
        var first = await SendHeartbeatAsync("g-late", "c1", ["v2-late"]);
        Assert.Empty(first.Assignment);

        var topic = await _logManager.CreateTopicAsync("v2-late", partitionCount: 2, cancellationToken: TestContext.Current.CancellationToken);
        var later = await SendHeartbeatAsync("g-late", "c1", null, first.MemberId, first.MemberEpoch, []);

        var assignment = Assert.Single(later.Assignment);
        Assert.Equal(topic.TopicId, assignment.TopicId);
        Assert.Equal([0, 1], assignment.Partitions.Order());
    }

    [Theory]
    [InlineData("sticky")]
    [InlineData("rack-aware")]
    public async Task Heartbeat_StickyGroup_AJoiningMemberGetsItsShare(string assignor)
    {
        var first = await SendHeartbeatAsync("g-sticky", "c1", [TopicA], serverAssignor: assignor);
        await SendHeartbeatAsync("g-sticky", "c2", [TopicA], serverAssignor: assignor);

        Assert.Equal([3, 3], TargetsOf("g-sticky").Values.Select(t => t.Length));
        Assert.Equal(6, Assert.Single(first.Assignment).Partitions.Count);
    }

    [Fact]
    public async Task Heartbeat_RackAwareGroup_MembersGetThePartitionsLedInTheirRack()
    {
        var state = ClusterOfThreeRacks();
        var a = await SendHeartbeatAsync("g-rack", "c1", [TopicA], serverAssignor: "rack-aware", rack: "c");
        var b = await SendHeartbeatAsync("g-rack", "c2", [TopicA], serverAssignor: "rack-aware", rack: "a");
        var c = await SendHeartbeatAsync("g-rack", "c3", [TopicA], serverAssignor: "rack-aware", rack: "b");

        // Partition p is led by broker p % 3 + 1, in rack a, b or c.
        var targets = TargetsOf("g-rack");
        Assert.Equal([2, 5], targets[a.MemberId]);
        Assert.Equal([0, 3], targets[b.MemberId]);
        Assert.Equal([1, 4], targets[c.MemberId]);

        // A broker that fails leaves the cluster state; its partitions are where they were, so nothing is assigned.
        var epoch = Describe("g-rack").GroupEpoch;
        state.RemoveBroker(2);
        a = await SendHeartbeatAsync("g-rack", "c1", null, a.MemberId, a.MemberEpoch);
        Assert.Equal(epoch, Describe("g-rack").GroupEpoch);

        // Partition 0 moves to rack c and partition 2 to rack a: so do the members that read them.
        SetReplicas(state, 0, 3, 2, 1);
        SetReplicas(state, 2, 1, 2, 3);
        await SendHeartbeatAsync("g-rack", "c1", null, a.MemberId, a.MemberEpoch);
        targets = TargetsOf("g-rack");
        Assert.Equal(epoch + 1, Describe("g-rack").GroupEpoch);
        Assert.Equal([0, 5], targets[a.MemberId]);
        Assert.Equal([2, 3], targets[b.MemberId]);
    }

    [Fact]
    public async Task Heartbeat_AMemberChangesItsRack_TheRackAwareGroupIsAssignedAnew()
    {
        ClusterOfThreeRacks();
        var a = await SendHeartbeatAsync("g-moves", "c1", [TopicA], serverAssignor: "rack-aware", rack: "a");
        var b = await SendHeartbeatAsync("g-moves", "c2", [TopicA], serverAssignor: "rack-aware", rack: "b");

        await SendHeartbeatAsync("g-moves", "c1", null, a.MemberId, a.MemberEpoch, rack: "c");

        var targets = TargetsOf("g-moves");
        Assert.Superset(new HashSet<int> { 2, 5 }, targets[a.MemberId].ToHashSet());
        Assert.Superset(new HashSet<int> { 1, 4 }, targets[b.MemberId].ToHashSet());
    }

    [Fact]
    public async Task TheGroupTakesTheAssignorMostOfItsMembersAskFor()
    {
        var a = await SendHeartbeatAsync("g-vote", "c1", [TopicA], serverAssignor: "roundrobin");
        var b = await SendHeartbeatAsync("g-vote", "c2", [TopicA], serverAssignor: "uniform");
        Assert.Equal("roundrobin", Describe("g-vote").AssignorName); // One vote each: the one in use stays.

        var c = await SendHeartbeatAsync("g-vote", "c3", [TopicA], serverAssignor: "uniform");
        Assert.Equal("uniform", Describe("g-vote").AssignorName);

        // The member in the minority says its name again and nothing moves; it used to win with every heartbeat.
        var epoch = Describe("g-vote").GroupEpoch;
        await SendHeartbeatAsync("g-vote", "c1", null, a.MemberId, a.MemberEpoch, serverAssignor: "roundrobin");
        Assert.Equal("uniform", Describe("g-vote").AssignorName);
        Assert.Equal(epoch, Describe("g-vote").GroupEpoch);

        // Those that asked for it leave.
        await SendHeartbeatAsync("g-vote", "c2", null, b.MemberId, -1);
        await SendHeartbeatAsync("g-vote", "c3", null, c.MemberId, -1);
        Assert.Equal("roundrobin", Describe("g-vote").AssignorName);
        await SendHeartbeatAsync("g-vote", "c1", null, a.MemberId, -1);
        await SendHeartbeatAsync("g-vote", "c4", [TopicA]);
        Assert.Equal("range", Describe("g-vote").AssignorName);
    }

    [Fact]
    public void TheVotesAreInTheGroupsRecords()
    {
        var group = new ConsumerGroupV2State { GroupId = "g-kept", AssignorName = "uniform" };
        foreach (var (id, assignor) in new[] { ("m1", "uniform"), ("m2", "uniform"), ("m3", "roundrobin"), ("m4", null) })
            group.Members[id] = new ConsumerGroupV2Member { MemberId = id, ClientId = id, ServerAssignor = assignor };

        var read = ConsumerGroupRecords.Read("g-kept", ConsumerGroupRecords.Of(group))!;

        Assert.Equal("uniform", read.AssignorName);
        Assert.Equal(["uniform", "uniform", "roundrobin", null], [.. read.Members.Values.OrderBy(m => m.MemberId).Select(m => m.ServerAssignor)]);
    }

    private Dictionary<string, int[]> TargetsOf(string group)
        => Describe(group).Members.ToDictionary(
            m => m.MemberId, m => m.TargetAssignment.SelectMany(t => t.Partitions).Order().ToArray());

    private ClusterState ClusterOfThreeRacks()
    {
        var state = new ClusterState();
        foreach (var (id, rack) in new[] { (1, "a"), (2, "b"), (3, "c") })
            state.RegisterBroker(id, "127.0.0.1", 9090 + id, rack);
        for (var p = 0; p < 6; p++)
            SetReplicas(state, p, (p % 3) + 1, ((p + 1) % 3) + 1, ((p + 2) % 3) + 1);
        _coordinator.SetClusterView(new ClusterView(state, 1, _ => true, () => 1));
        return state;
    }

    private static void SetReplicas(ClusterState state, int partition, params int[] replicas)
    {
        var tp = new TopicPartition { Topic = TopicA, Partition = partition };
        state.SetPartitionState(tp, new PartitionState { TopicPartition = tp, LeaderBrokerId = replicas[0], Replicas = [.. replicas], Isr = [.. replicas] });
    }

    private async Task<ConsumerHeartbeatResult> SendHeartbeatAsync(
        string group,
        string clientId,
        List<string>? subscribed,
        string? memberId = null,
        int memberEpoch = 0,
        List<ConsumerTopicPartitions>? owned = null,
        string? serverAssignor = null,
        int rebalanceTimeoutMs = -1,
        string? rack = null)
    {
        return await _coordinator.HeartbeatAsync(new ConsumerHeartbeatCommand
        {
            ClientId = clientId,
            GroupId = group,
            MemberId = memberId ?? "",
            MemberEpoch = memberEpoch,
            SubscribedTopicNames = subscribed,
            ServerAssignor = serverAssignor,
            OwnedTopicPartitions = owned,
            RebalanceTimeoutMs = rebalanceTimeoutMs,
            RackId = rack,
        }, TestContext.Current.CancellationToken);
    }

    private ConsumerGroupDescription Describe(string groupId)
    {
        var resp = _coordinator.Describe([groupId]);
        return Assert.Single(resp);
    }

    private static List<ConsumerTopicPartitions> AssignmentToOwned(
        IReadOnlyList<ConsumerTopicPartitions> assignment)
    {
        var result = new List<ConsumerTopicPartitions>(assignment.Count);
        foreach (var t in assignment)
        {
            result.Add(new ConsumerTopicPartitions(t.TopicId, [.. t.Partitions]));
        }
        return result;
    }
}
