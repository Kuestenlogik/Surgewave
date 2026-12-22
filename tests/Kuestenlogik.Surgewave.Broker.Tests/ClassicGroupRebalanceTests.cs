using Kuestenlogik.Surgewave.Coordination.Consumer;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The classic group protocol rebalances (#216). A member that joined later used to be added to the running
/// generation without anyone being told, so the first member kept every partition and the later one got none.
/// </summary>
public sealed class ClassicGroupRebalanceTests
{
    private const string Group = "orders-app";
    private const int SessionTimeoutMs = 10_000;
    private const int RebalanceTimeoutMs = 30_000;

    private readonly FakeTimeProvider _time = new();
    private readonly ConsumerGroupCoordinator _coordinator;
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public ClassicGroupRebalanceTests()
    {
        _coordinator = new ConsumerGroupCoordinator(NullLogger<ConsumerGroupCoordinator>.Instance, timeProvider: _time);
    }

    [Fact]
    public async Task AMemberAloneFormsGenerationOneAndLeadsIt()
    {
        var join = await JoinAsync(string.Empty);

        Assert.Equal(ConsumerGroupErrorStatus.None, join.Status);
        Assert.Equal(1, join.GenerationId);
        Assert.Equal(join.MemberId, join.LeaderId);
        Assert.Single(join.Members);
    }

    // #330 — whoever holds the coordinator is told of a change of its groups instead of asking again and again.
    [Fact]
    public async Task AChangeOfAGroupIsTold()
    {
        var joined = _coordinator.GroupsChanged;
        var member = await JoinAsync(string.Empty);
        Assert.True(joined.IsCompletedSuccessfully);
        Assert.Equal(1, Assert.Single(_coordinator.GetGroupSummaries()).MemberCount);

        var left = _coordinator.GroupsChanged;
        Assert.False(left.IsCompleted);
        _coordinator.LeaveGroup(new LeaveGroupCommand { GroupId = Group, MemberId = member.MemberId, Members = [] });
        Assert.True(left.IsCompletedSuccessfully);
        Assert.Equal(0, Assert.Single(_coordinator.GetGroupSummaries()).MemberCount);

        var gone = _coordinator.GroupsChanged;
        await _coordinator.DeleteGroupsAsync([Group], _ct);
        Assert.True(gone.IsCompletedSuccessfully);
        Assert.Empty(_coordinator.GetGroupSummaries());
    }

    // #286 — Kafka holds the first round of an empty group, so consumers started together share its first generation.
    [Fact]
    public async Task ConsumersThatStartTogetherShareTheFirstGeneration()
    {
        var coordinator = WithInitialDelay();
        var firstJoin = coordinator.JoinGroupAsync(Command(string.Empty), _ct);
        _time.Advance(InitialDelay / 2);
        var secondJoin = coordinator.JoinGroupAsync(Command(string.Empty), _ct);

        // The second one prolongs the wait by as much again, as others may be on their way.
        _time.Advance(InitialDelay / 2);
        Assert.False(firstJoin.IsCompleted);
        _time.Advance(InitialDelay);

        var first = await firstJoin;
        var second = await secondJoin;
        Assert.Equal((1, 1), (first.GenerationId, second.GenerationId));
        Assert.Equal(2, first.Members.Count);
    }

    [Fact]
    public async Task AMemberThatStaysAloneWaitsForTheInitialDelayOnce()
    {
        var coordinator = WithInitialDelay();
        var join = coordinator.JoinGroupAsync(Command(string.Empty), _ct);
        Assert.False(join.IsCompleted);
        _time.Advance(InitialDelay);
        var member = await join;
        Assert.Single(member.Members);

        // It is the wait of a group without members only: whoever rejoins a running one is answered at once.
        Assert.Equal(2, (await coordinator.JoinGroupAsync(Command(member.MemberId), _ct)).GenerationId);

        // Once everybody left, the next one starts it again.
        coordinator.LeaveGroup(new LeaveGroupCommand { GroupId = Group, MemberId = member.MemberId, Members = [] });
        Assert.False(coordinator.JoinGroupAsync(Command(string.Empty), _ct).IsCompleted);
    }

    [Fact]
    public async Task MembersThatKeepComingDoNotProlongTheInitialDelayPastTheRebalanceTimeout()
    {
        var coordinator = WithInitialDelay();
        var joins = new List<Task<JoinGroupResult>>();
        for (var elapsed = TimeSpan.Zero; elapsed < TimeSpan.FromMilliseconds(RebalanceTimeoutMs); elapsed += InitialDelay / 2)
        {
            joins.Add(coordinator.JoinGroupAsync(Command(string.Empty), _ct));
            Assert.All(joins, join => Assert.False(join.IsCompleted));
            _time.Advance(InitialDelay / 2);
        }

        var joined = await Task.WhenAll(joins);
        Assert.All(joined, join => Assert.Equal(1, join.GenerationId));
        Assert.Equal(joins.Count, joined.Single(join => join.MemberId == join.LeaderId).Members.Count);
    }

    [Fact]
    public async Task AMemberThatGoesAwayDuringTheInitialDelayDoesNotHoldTheOthersUp()
    {
        var coordinator = WithInitialDelay();
        using var gone = new CancellationTokenSource();
        var leaves = coordinator.JoinGroupAsync(Command(string.Empty), gone.Token);
        var stays = coordinator.JoinGroupAsync(Command(string.Empty), _ct);
        await gone.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leaves);
        Assert.False(stays.IsCompleted);

        _time.Advance(InitialDelay);
        _time.Advance(InitialDelay);
        Assert.Single((await stays).Members);
    }

    private static readonly TimeSpan InitialDelay = TimeSpan.FromSeconds(3);

    private ConsumerGroupCoordinator WithInitialDelay() =>
        new(NullLogger<ConsumerGroupCoordinator>.Instance, timeProvider: _time) { InitialRebalanceDelay = InitialDelay };

    [Fact]
    public async Task ASecondMemberStartsARebalanceThatBothJoin()
    {
        var first = await JoinAsync(string.Empty);
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1]));

        // The newcomer's join is held: the round waits for the member it already has.
        var secondJoin = JoinAsync(string.Empty);
        Assert.False(secondJoin.IsCompleted);

        // The first member learns of it from its heartbeat and rejoins; then the round completes for both.
        Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(first.MemberId, first.GenerationId));
        var firstAgain = await JoinAsync(first.MemberId);
        var second = await secondJoin;

        Assert.Equal(2, firstAgain.GenerationId);
        Assert.Equal(2, second.GenerationId);
        Assert.Equal(first.MemberId, firstAgain.LeaderId);
        Assert.Equal(first.MemberId, second.LeaderId);
        Assert.Equal(2, firstAgain.Members.Count); // the leader sees both subscriptions
        Assert.Empty(second.Members);
    }

    [Fact]
    public async Task AFollowersSyncWaitsForTheLeadersAssignment()
    {
        var (leader, follower) = await TwoMembersAsync();

        var followerSync = SyncAsync(follower.MemberId, follower.GenerationId);
        Assert.False(followerSync.IsCompleted);

        var leaderSync = await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (follower.MemberId, [2]));

        Assert.Equal([1], leaderSync.Assignment);
        Assert.Equal([2], (await followerSync).Assignment);
        Assert.Equal(ConsumerGroupErrorStatus.None, Heartbeat(follower.MemberId, follower.GenerationId));
    }

    [Fact]
    public async Task AMemberThatDoesNotRejoinIsDroppedWhenTheRebalanceTimeoutPasses()
    {
        var (leader, follower) = await TwoMembersAsync();
        await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (follower.MemberId, [2]));

        var thirdJoin = JoinAsync(string.Empty);
        var leaderJoin = JoinAsync(leader.MemberId);
        Assert.False(thirdJoin.IsCompleted);

        // The follower heartbeats, so its session stays alive, but never rejoins: the rebalance timeout ends the wait.
        for (var elapsed = 0; elapsed < RebalanceTimeoutMs; elapsed += SessionTimeoutMs / 2)
        {
            Assert.False(thirdJoin.IsCompleted);
            Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(follower.MemberId, follower.GenerationId));
            _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));
        }

        var third = await thirdJoin;
        var leaderAgain = await leaderJoin;
        Assert.Equal(3, third.GenerationId);
        Assert.Equal(2, leaderAgain.Members.Count);
        Assert.DoesNotContain(leaderAgain.Members, m => m.MemberId == follower.MemberId);
        Assert.Equal(ConsumerGroupErrorStatus.UnknownMember, Heartbeat(follower.MemberId, follower.GenerationId));
    }

    [Fact]
    public async Task AMemberWhoseSessionRunsOutLeavesAndTheRestRebalance()
    {
        var (leader, follower) = await TwoMembersAsync();
        await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (follower.MemberId, [2]));

        // The leader keeps heartbeating, the follower goes quiet.
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));
        Assert.Equal(ConsumerGroupErrorStatus.None, Heartbeat(leader.MemberId, leader.GenerationId));
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));

        Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(leader.MemberId, leader.GenerationId));
        var alone = await JoinAsync(leader.MemberId);
        Assert.Equal(3, alone.GenerationId);
        Assert.Single(alone.Members);
    }

    [Fact]
    public async Task ALeavingMemberStartsARebalanceForTheOthers()
    {
        var (leader, follower) = await TwoMembersAsync();
        await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (follower.MemberId, [2]));

        var left = _coordinator.LeaveGroup(new LeaveGroupCommand { GroupId = Group, MemberId = follower.MemberId, Members = [] });
        Assert.Equal(ConsumerGroupErrorStatus.None, left.Status);

        Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(leader.MemberId, leader.GenerationId));
        Assert.Single((await JoinAsync(leader.MemberId)).Members);
    }

    [Fact]
    public async Task AnOlderGenerationIsRefused()
    {
        var (leader, _) = await TwoMembersAsync();

        Assert.Equal(ConsumerGroupErrorStatus.IllegalGeneration, Heartbeat(leader.MemberId, leader.GenerationId - 1));
        Assert.Equal(ConsumerGroupErrorStatus.IllegalGeneration,
            (await SyncAsync(leader.MemberId, leader.GenerationId - 1)).Status);
    }

    [Fact]
    public async Task AJoinUnderAMemberIdTheGroupDoesNotKnowIsRefused()
    {
        await JoinAsync(string.Empty);

        var join = await JoinAsync("gone-member");

        Assert.Equal(ConsumerGroupErrorStatus.UnknownMember, join.Status);
        Assert.Equal(-1, join.GenerationId);
    }

    [Fact]
    public async Task AJoinWhoseConnectionCloses_DoesNotCountAsRejoined()
    {
        var (first, second) = await TwoMembersAsync();
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1]), (second.MemberId, [2]));

        using var gone = new CancellationTokenSource();
        var abandoned = _coordinator.JoinGroupAsync(Command(second.MemberId), gone.Token);
        await gone.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);

        // The first member rejoins; the second is still a member that has not, so the round waits — until its session
        // runs out.
        var rejoin = JoinAsync(first.MemberId);
        Assert.False(rejoin.IsCompleted);
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs));
        Assert.Single((await rejoin).Members);
    }

    [Fact]
    public async Task ANewcomerWhoseConnectionCloses_DoesNotHoldTheOthersUp()
    {
        var first = await JoinAsync(string.Empty);
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1]));

        using var gone = new CancellationTokenSource();
        var abandoned = _coordinator.JoinGroupAsync(Command(string.Empty), gone.Token);
        await gone.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);

        // It was never told the member id it was given, and cannot come back under it.
        Assert.Single((await JoinAsync(first.MemberId)).Members);
    }

    [Fact]
    public void ASyncGroupThatMeetsACoordinatorStillLoadingIsToldToRejoin()
    {
        // COORDINATOR_LOAD_IN_PROGRESS is not among what the classic Java consumer expects of a SyncGroup response:
        // it raises it as a non-retriable error, its poll throws, a Connect worker exits (KAFKA-21468).
        Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress,
            ConsumerGroupCoordinator.SyncRefusalFor(Coordination.CoordinatorOwnership.Loading));
        Assert.Equal(ConsumerGroupErrorStatus.NotCoordinator,
            ConsumerGroupCoordinator.SyncRefusalFor(Coordination.CoordinatorOwnership.NotOwned));
        Assert.Null(ConsumerGroupCoordinator.SyncRefusalFor(Coordination.CoordinatorOwnership.Owned));
    }

    [Fact]
    public async Task AGroupThatRebalancesIsDescribedWithoutTheAssignmentsOfTheGenerationBefore()
    {
        var first = await JoinAsync(string.Empty);
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1]));
        Assert.Equal([1], Assert.Single(_coordinator.DescribeGroups([Group])[0].Members).MemberAssignment);

        // A newcomer starts a round: what the first member holds is the generation's before (KAFKA-21648).
        var secondJoin = JoinAsync(string.Empty);
        var rebalancing = _coordinator.DescribeGroups([Group])[0];
        Assert.Equal("PreparingRebalance", rebalancing.GroupState);
        Assert.All(rebalancing.Members, m => Assert.Empty(m.MemberAssignment));

        // The round completes and the leader assigns: the description has the new assignments.
        var leader = await JoinAsync(first.MemberId);
        var second = await secondJoin;
        await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (second.MemberId, [2]));
        var stable = _coordinator.DescribeGroups([Group])[0];
        Assert.Equal("Stable", stable.GroupState);
        Assert.Equal([2], stable.Members.Single(m => m.MemberId == second.MemberId).MemberAssignment);
    }

    [Fact]
    public async Task AMemberThatIsGoneAfterItsJoinWasHeldPastItsSessionLeavesItsPartitions()
    {
        var first = await JoinAsync(string.Empty);
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1, 2]));
        var secondJoin = JoinAsync(string.Empty);

        // The first member takes longer to rejoin than the second one's session lasts.
        for (var elapsed = 0; elapsed <= SessionTimeoutMs; elapsed += SessionTimeoutMs / 2)
        {
            Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(first.MemberId, first.GenerationId));
            _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));
        }
        first = await JoinAsync(first.MemberId);
        var second = await secondJoin;
        await SyncAsync(first.MemberId, first.GenerationId, (first.MemberId, [1]), (second.MemberId, [2]));

        // The second one is never heard from again.
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));
        Assert.Equal(ConsumerGroupErrorStatus.None, Heartbeat(first.MemberId, first.GenerationId));
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));

        Assert.Equal(ConsumerGroupErrorStatus.RebalanceInProgress, Heartbeat(first.MemberId, first.GenerationId));
        Assert.Single((await JoinAsync(first.MemberId)).Members);
    }

    [Fact]
    public async Task AMemberWhoseHeldJoinIsGivenUpAfterItsSessionIsDropped()
    {
        var (leader, follower) = await TwoMembersAsync();
        await SyncAsync(leader.MemberId, leader.GenerationId, (leader.MemberId, [1]), (follower.MemberId, [2]));
        using var gone = new CancellationTokenSource();
        var rejoin = _coordinator.JoinGroupAsync(Command(follower.MemberId), gone.Token);
        for (var elapsed = 0; elapsed <= SessionTimeoutMs; elapsed += SessionTimeoutMs / 2)
        {
            Heartbeat(leader.MemberId, leader.GenerationId);
            _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs / 2));
        }
        await gone.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => rejoin);

        var again = JoinAsync(leader.MemberId);
        Assert.False(again.IsCompleted); // the follower has one session more to come back
        _time.Advance(TimeSpan.FromMilliseconds(SessionTimeoutMs));

        Assert.Single((await again.WaitAsync(TimeSpan.FromSeconds(30), _ct)).Members);
    }

    private async Task<(JoinGroupResult Leader, JoinGroupResult Follower)> TwoMembersAsync()
    {
        var first = await JoinAsync(string.Empty);
        var secondJoin = JoinAsync(string.Empty);
        var leader = await JoinAsync(first.MemberId);
        var follower = await secondJoin;
        Assert.Equal(leader.GenerationId, follower.GenerationId);
        return (leader, follower);
    }

    private Task<JoinGroupResult> JoinAsync(string memberId) => _coordinator.JoinGroupAsync(Command(memberId), _ct);

    private static JoinGroupCommand Command(string memberId) => new()
    {
        GroupId = Group,
        MemberId = memberId,
        ClientId = "test",
        ProtocolType = "consumer",
        SessionTimeoutMs = SessionTimeoutMs,
        RebalanceTimeoutMs = RebalanceTimeoutMs,
        Protocols = [new GroupJoinProtocol("range", [])],
    };

    private Task<SyncGroupResult> SyncAsync(string memberId, int generation, params (string MemberId, byte[] Assignment)[] assignments) =>
        _coordinator.SyncGroupAsync(new SyncGroupCommand
        {
            GroupId = Group,
            MemberId = memberId,
            GenerationId = generation,
            Assignments = [.. assignments.Select(a => new SyncGroupAssignmentInput(a.MemberId, a.Assignment))],
        }, _ct);

    private ConsumerGroupErrorStatus Heartbeat(string memberId, int generation) =>
        _coordinator.Heartbeat(new GroupHeartbeatCommand(Group, memberId, generation)).Status;
}
