using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Unit tests for NativeGroupCoordinator - isolated tests without broker startup.
/// Tests consumer group lifecycle, membership management, and offset tracking.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public class NativeGroupCoordinatorTests
{
    private readonly NativeGroupCoordinator _coordinator;

    public NativeGroupCoordinatorTests()
    {
        _coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance);
    }

    #region JoinGroup Tests

    [Fact]
    public async Task JoinGroup_NewGroup_CreatesGroupAndAssignsMember()
    {
        var groupId = "test-group";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var result = await _coordinator.JoinGroupAsync(
            groupId,
            memberId: null,
            groupInstanceId: null,
            clientId: "test-client",
            protocolType: "consumer",
            sessionTimeoutMs: 10000,
            rebalanceTimeoutMs: 30000,
            protocols);

        Assert.Equal(0, result.ErrorCode);
        Assert.Equal(1, result.GenerationId);
        Assert.Equal("range", result.ProtocolName);
        Assert.NotEmpty(result.MemberId);
        Assert.StartsWith("test-client-", result.MemberId);
        Assert.Equal(result.MemberId, result.LeaderId); // First member is leader
        Assert.Single(result.Members); // Leader gets member list
    }

    [Fact]
    public async Task ASecondMemberWaitsForTheFirstToRejoin_AndTheLeadersAssignmentReachesIt()
    {
        var ct = TestContext.Current.CancellationToken;
        const string groupId = "test-group-2";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };
        var first = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols, ct);
        await _coordinator.SyncGroupAsync(groupId, first.MemberId, first.GenerationId, [new(first.MemberId, [1])], ct);

        var joining = _coordinator.JoinGroupAsync(groupId, null, null, "client-2", "consumer", 10000, 30000, protocols, ct);
        Assert.False(joining.IsCompleted);
        Assert.Equal(11, _coordinator.Heartbeat(groupId, first.MemberId, first.GenerationId).ErrorCode); // RebalanceInProgress

        var leader = await _coordinator.JoinGroupAsync(
            groupId, first.MemberId, null, "client-1", "consumer", 10000, 30000, protocols, ct);
        var follower = await joining;

        Assert.Equal(first.GenerationId + 1, leader.GenerationId);
        Assert.Equal(leader.GenerationId, follower.GenerationId);
        Assert.Equal(first.MemberId, follower.LeaderId);
        Assert.Equal(2, leader.Members.Count);
        Assert.Empty(follower.Members); // only the leader gets the members

        // The follower's sync used to be answered at once, with nothing: it then never learned its partitions (#42).
        var syncing = _coordinator.SyncGroupAsync(groupId, follower.MemberId, follower.GenerationId, [], ct);
        Assert.False(syncing.IsCompleted);
        await _coordinator.SyncGroupAsync(groupId, leader.MemberId, leader.GenerationId,
            [new(leader.MemberId, [1]), new(follower.MemberId, [2])], ct);
        Assert.Equal([2], (await syncing).Assignment);
        Assert.Equal(0, _coordinator.Heartbeat(groupId, first.MemberId, leader.GenerationId).ErrorCode);
    }

    /// <summary>
    /// A member that has gone without leaving is out of the group when its session runs out, and the others rebalance.
    /// It used to stay until somebody else joined, and its partitions with it.
    /// </summary>
    [Fact]
    public async Task AMemberThatIsNoLongerHeardFromIsDropped()
    {
        var ct = TestContext.Current.CancellationToken;
        const string groupId = "session-group";
        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
        var coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance, timeProvider: time);
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };
        var first = await coordinator.JoinGroupAsync(groupId, null, null, "a", "consumer", 10000, 30000, protocols, ct);
        var joining = coordinator.JoinGroupAsync(groupId, null, null, "b", "consumer", 10000, 30000, protocols, ct);
        first = await coordinator.JoinGroupAsync(groupId, first.MemberId, null, "a", "consumer", 10000, 30000, protocols, ct);
        var second = await joining;
        await coordinator.SyncGroupAsync(groupId, first.MemberId, first.GenerationId,
            [new(first.MemberId, [1]), new(second.MemberId, [2])], ct);

        time.Advance(TimeSpan.FromSeconds(6));
        Assert.Equal(0, coordinator.Heartbeat(groupId, first.MemberId, first.GenerationId).ErrorCode);
        time.Advance(TimeSpan.FromSeconds(6));

        Assert.Equal(11, coordinator.Heartbeat(groupId, first.MemberId, first.GenerationId).ErrorCode); // RebalanceInProgress
        Assert.Equal(15, coordinator.Heartbeat(groupId, second.MemberId, second.GenerationId).ErrorCode); // UnknownMemberId
        Assert.Single(coordinator.DescribeGroup(groupId).Members);
    }

    [Fact]
    public async Task JoinGroup_WithExistingMemberId_UpdatesMember()
    {
        var groupId = "test-group-3";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        // First join
        var result1 = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        // Rejoin with same member ID
        var result2 = await _coordinator.JoinGroupAsync(
            groupId, result1.MemberId, null, "client-1", "consumer", 10000, 30000, protocols);

        Assert.Equal(0, result2.ErrorCode);
        Assert.Equal(result1.MemberId, result2.MemberId);
        Assert.Equal(result1.GenerationId + 1, result2.GenerationId); // every round is a generation
    }

    [Fact]
    public async Task JoinGroup_WithStaticMembership_UsesGroupInstanceId()
    {
        var groupId = "test-group-static";
        var instanceId = "static-instance-1";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var result = await _coordinator.JoinGroupAsync(
            groupId, null, instanceId, "client-1", "consumer", 10000, 30000, protocols);

        Assert.Equal(0, result.ErrorCode);
        Assert.NotEmpty(result.MemberId);
    }

    #endregion

    #region SyncGroup Tests

    [Fact]
    public async Task SyncGroup_LeaderWithAssignments_StoresAssignments()
    {
        var groupId = "sync-group-1";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        // Join
        var joinResult = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        // Sync with assignments
        var assignment = new byte[] { 1, 2, 3, 4 };
        var assignments = new List<MemberAssignment>
        {
            new(joinResult.MemberId, assignment)
        };

        var syncResult = await _coordinator.SyncGroupAsync(
            groupId, joinResult.MemberId, joinResult.GenerationId, assignments);

        Assert.Equal(0, syncResult.ErrorCode);
        Assert.Equal(assignment, syncResult.Assignment);
    }

    [Fact]
    public async Task SyncGroup_UnknownGroup_ReturnsError()
    {
        var result = await _coordinator.SyncGroupAsync(
            "unknown-group", "member-1", 1, new List<MemberAssignment>());

        Assert.Equal(10, result.ErrorCode); // GroupNotFound
    }

    [Fact]
    public async Task SyncGroup_UnknownMember_ReturnsError()
    {
        var groupId = "sync-group-2";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = await _coordinator.SyncGroupAsync(
            groupId, "unknown-member", 1, new List<MemberAssignment>());

        Assert.Equal(15, result.ErrorCode); // UnknownMemberId
    }

    #endregion

    #region Heartbeat Tests

    [Fact]
    public async Task Heartbeat_ValidMember_ReturnsSuccess()
    {
        var groupId = "heartbeat-group-1";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var joinResult = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);
        // JoinGroup leaves the group in PreparingRebalance; only a completed SyncGroup
        // makes it Stable, which is when heartbeats succeed (#116).
        await _coordinator.SyncGroupAsync(groupId, joinResult.MemberId, joinResult.GenerationId,
            [new MemberAssignment(joinResult.MemberId, [1])]);

        var result = _coordinator.Heartbeat(groupId, joinResult.MemberId, joinResult.GenerationId);

        Assert.Equal(0, result.ErrorCode);
    }

    [Fact]
    public async Task Heartbeat_WhileGroupIsRebalancing_ReturnsRebalanceInProgress()
    {
        var groupId = "heartbeat-group-rebalance";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var first = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);
        await _coordinator.SyncGroupAsync(groupId, first.MemberId, first.GenerationId,
            [new MemberAssignment(first.MemberId, [1])]);
        Assert.Equal(0, _coordinator.Heartbeat(groupId, first.MemberId, first.GenerationId).ErrorCode);

        // A second member joining puts the group back into PreparingRebalance: the first member
        // must be told to rejoin, otherwise it keeps consuming its stale assignment forever (#116).
        _ = _coordinator.JoinGroupAsync(groupId, null, null, "client-2", "consumer", 10000, 30000, protocols);

        var result = _coordinator.Heartbeat(groupId, first.MemberId, first.GenerationId);

        Assert.Equal(11, result.ErrorCode); // RebalanceInProgress
    }

    [Fact]
    public void Heartbeat_UnknownGroup_ReturnsError()
    {
        var result = _coordinator.Heartbeat("unknown-group", "member-1", 1);

        Assert.Equal(10, result.ErrorCode); // GroupNotFound
    }

    [Fact]
    public async Task Heartbeat_UnknownMember_ReturnsError()
    {
        var groupId = "heartbeat-group-2";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = _coordinator.Heartbeat(groupId, "unknown-member", 1);

        Assert.Equal(15, result.ErrorCode); // UnknownMemberId
    }

    [Fact]
    public async Task Heartbeat_WrongGeneration_ReturnsError()
    {
        var groupId = "heartbeat-group-3";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var joinResult = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = _coordinator.Heartbeat(groupId, joinResult.MemberId, joinResult.GenerationId + 1);

        Assert.Equal(16, result.ErrorCode); // IllegalGeneration
    }

    #endregion

    #region LeaveGroup Tests

    [Fact]
    public async Task LeaveGroup_ValidMember_RemovesMember()
    {
        var groupId = "leave-group-1";
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var joinResult = await _coordinator.JoinGroupAsync(
            groupId, null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = _coordinator.LeaveGroup(groupId, joinResult.MemberId);

        Assert.Equal(0, result.ErrorCode);

        // Verify member is removed by checking heartbeat fails
        var heartbeatResult = _coordinator.Heartbeat(groupId, joinResult.MemberId, joinResult.GenerationId);
        Assert.Equal(15, heartbeatResult.ErrorCode); // UnknownMemberId
    }

    [Fact]
    public void LeaveGroup_UnknownGroup_ReturnsError()
    {
        var result = _coordinator.LeaveGroup("unknown-group", "member-1");

        Assert.Equal(10, result.ErrorCode); // GroupNotFound
    }

    #endregion

    #region ListGroups / DescribeGroup Tests

    [Fact]
    public async Task ListGroups_ReturnsAllGroups()
    {
        var coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance);
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        await coordinator.JoinGroupAsync("group-a", null, null, "client-1", "consumer", 10000, 30000, protocols);
        await coordinator.JoinGroupAsync("group-b", null, null, "client-2", "consumer", 10000, 30000, protocols);

        var groups = coordinator.ListGroups();

        Assert.Equal(2, groups.Count);
        Assert.Contains(groups, g => g.GroupId == "group-a");
        Assert.Contains(groups, g => g.GroupId == "group-b");
    }

    [Fact]
    public async Task DescribeGroup_ReturnsGroupDetails()
    {
        var coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance);
        var protocols = new List<GroupProtocol> { new("range", new byte[] { 1, 2, 3 }) };

        await coordinator.JoinGroupAsync("describe-group", null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = coordinator.DescribeGroup("describe-group");

        Assert.Equal(0, result.ErrorCode);
        Assert.Equal("describe-group", result.GroupId);
        Assert.Equal("consumer", result.ProtocolType);
        Assert.Equal("range", result.ProtocolName);
        Assert.Single(result.Members);
    }

    [Fact]
    public void DescribeGroup_UnknownGroup_ReturnsError()
    {
        var result = _coordinator.DescribeGroup("unknown-group");

        Assert.Equal(10, result.ErrorCode); // GroupNotFound
    }

    #endregion

    #region DeleteGroup Tests

    [Fact]
    public async Task DeleteGroup_EmptyGroup_DeletesSuccessfully()
    {
        var coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance);
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        var joinResult = await coordinator.JoinGroupAsync("delete-group", null, null, "client-1", "consumer", 10000, 30000, protocols);
        coordinator.LeaveGroup("delete-group", joinResult.MemberId);

        var result = coordinator.DeleteGroup("delete-group");

        Assert.Equal(0, result.ErrorCode);

        // Verify group is deleted
        var describeResult = coordinator.DescribeGroup("delete-group");
        Assert.Equal(10, describeResult.ErrorCode); // GroupNotFound
    }

    [Fact]
    public async Task DeleteGroup_NonEmptyGroup_ReturnsError()
    {
        var coordinator = new NativeGroupCoordinator(NullLogger<NativeGroupCoordinator>.Instance);
        var protocols = new List<GroupProtocol> { new("range", Array.Empty<byte>()) };

        await coordinator.JoinGroupAsync("delete-group-2", null, null, "client-1", "consumer", 10000, 30000, protocols);

        var result = coordinator.DeleteGroup("delete-group-2");

        Assert.Equal(18, result.ErrorCode); // GroupNotEmpty
    }

    [Fact]
    public void DeleteGroup_UnknownGroup_ReturnsError()
    {
        var result = _coordinator.DeleteGroup("unknown-group");

        Assert.Equal(10, result.ErrorCode); // GroupNotFound
    }

    #endregion

    #region Offset Management Tests

    [Fact]
    public async Task CommitOffset_StoresOffset()
    {
        var groupId = "offset-group-1";
        var topic = "test-topic";
        var partition = 0;
        var offset = 100L;

        var result = await _coordinator.CommitOffsetAsync(
            groupId, "member-1", 1, topic, partition, offset, null, TestContext.Current.CancellationToken);

        Assert.Equal(0, result.ErrorCode);
    }

    [Fact]
    public async Task FetchOffset_ReturnsCommittedOffset()
    {
        var groupId = "offset-group-2";
        var topic = "test-topic";
        var partition = 0;
        var offset = 200L;

        await _coordinator.CommitOffsetAsync(groupId, "member-1", 1, topic, partition, offset, null, TestContext.Current.CancellationToken);

        var result = _coordinator.FetchOffset(groupId, topic, partition);

        Assert.Equal(0, result.ErrorCode);
        Assert.Equal(offset, result.Offset);
    }

    [Fact]
    public void FetchOffset_UnknownOffset_ReturnsMinusOne()
    {
        var result = _coordinator.FetchOffset("unknown-group", "unknown-topic", 0);

        Assert.Equal(0, result.ErrorCode);
        Assert.Equal(-1, result.Offset);
    }

    [Fact]
    public async Task CommitOffset_AutoCreatesGroup()
    {
        var groupId = "auto-create-group";
        var topic = "test-topic";

        // Commit to non-existent group - should auto-create
        var result = await _coordinator.CommitOffsetAsync(groupId, "member-1", 0, topic, 0, 50L, null, TestContext.Current.CancellationToken);

        Assert.Equal(0, result.ErrorCode);

        // Verify offset is stored
        var fetchResult = _coordinator.FetchOffset(groupId, topic, 0);
        Assert.Equal(50L, fetchResult.Offset);
    }

    #endregion

    #region FindCoordinator Tests

    [Fact]
    public void FindCoordinator_NamesTheLocatorsCoordinator()
    {
        // The broker's own id, host and port — it used to answer broker 0 at localhost:9092 regardless (#204).
        _coordinator.SetCoordinatorLocator(
            new Kuestenlogik.Surgewave.Coordination.Coordinators.LocalCoordinatorLocator(4, () => "10.1.2.3", () => 19092));

        var result = _coordinator.FindCoordinator("test-group", 0);

        Assert.Equal(0, result.ErrorCode);
        Assert.Equal(4, result.CoordinatorId);
        Assert.Equal("10.1.2.3", result.Host);
        Assert.Equal(19092, result.Port);
    }

    [Fact]
    public void FindCoordinator_WithoutALocator_IsNotAvailable()
    {
        var result = _coordinator.FindCoordinator("test-group", 0);

        Assert.Equal((ushort)Kuestenlogik.Surgewave.Protocol.Native.SurgewaveErrorCode.CoordinatorNotAvailable, result.ErrorCode);
    }

    #endregion
}
