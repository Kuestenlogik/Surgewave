using Kuestenlogik.Surgewave.Broker.Coordination;
using Kuestenlogik.Surgewave.Broker.StreamsGroups;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Streams;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Streams groups (KIP-1071, #192): who runs which task, the internal topics the broker creates, the epochs that fence
/// a member, and the records another coordinator goes on from. <c>JavaStreamsGroupTests</c> has the same with Apache
/// Kafka's own Streams client.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class StreamsGroupCoordinatorTests : IDisposable
{
    private const string Group = "app";
    private const string Source = "lines";
    private const string Repartition = "app-counts-repartition";
    private const string Changelog = "app-counts-changelog";

    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-streams-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _logManager;
    private readonly ManualTime _time = new();
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    // Another member than the last to ask is told of its tasks when it asks next: what each has now, as a client keeps it.
    private readonly Dictionary<string, Client> _clients = new(StringComparer.Ordinal);

    public StreamsGroupCoordinatorTests()
    {
        Directory.CreateDirectory(_dataDir);
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
    }

    public void Dispose()
    {
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
    }

    [Fact]
    public async Task TheFirstMemberGetsEveryTaskAndTheInternalTopicsAreThere()
    {
        await SourceAsync(partitions: 3);
        var coordinator = Coordinator();

        var joined = await JoinAsync(coordinator, "a");

        Assert.Equal(StreamsGroupErrorStatus.None, joined.Error);
        Assert.Empty(joined.Statuses);
        Assert.Equal(["0:0,1,2", "1:0,1,2"], Named(joined.ActiveTasks));
        Assert.Equal(3, _logManager.GetTopicMetadata(Repartition)?.PartitionCount);
        Assert.Equal(3, _logManager.GetTopicMetadata(Changelog)?.PartitionCount);
        Assert.Equal("compact", _logManager.GetTopicMetadata(Changelog)?.Config.GetValueOrDefault("cleanup.policy"));
        Assert.Equal(StreamsGroupPhase.Stable, Describe(coordinator).Phase);
    }

    [Fact]
    public async Task AJoiningMemberGetsATaskOnlyOnceItsOwnerGaveItUp()
    {
        await SourceAsync(partitions: 4);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");

        var joined = await JoinAsync(coordinator, "b");
        Assert.Empty(joined.ActiveTasks!);

        // a is told to give up half, and has the other half still.
        var told = await BeatAsync(coordinator, "a");
        Assert.Equal(4, Count(told.ActiveTasks));
        Assert.Empty((await BeatAsync(coordinator, "b")).ActiveTasks!);
        Assert.Equal(StreamsGroupPhase.Reconciling, Describe(coordinator).Phase);

        // It says so with its next heartbeat; then they are b's.
        await BeatAsync(coordinator, "a");
        await BeatAsync(coordinator, "b");

        Assert.Equal(8, _clients["a"].Active.Concat(_clients["b"].Active).Distinct().Count());
        Assert.Equal((4, 4), (_clients["a"].Active.Count, _clients["b"].Active.Count));
        Assert.Equal(StreamsGroupPhase.Stable, Describe(coordinator).Phase);
    }

    [Fact]
    public async Task TasksStayWhereTheyAreWhenMembersComeAndGo()
    {
        await SourceAsync(partitions: 6);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");
        await JoinAsync(coordinator, "b");
        await SettleAsync(coordinator);
        var (a, b) = (_clients["a"].Active.ToHashSet(), _clients["b"].Active.ToHashSet());

        await JoinAsync(coordinator, "c");
        await SettleAsync(coordinator);
        Assert.Subset(a, _clients["a"].Active.ToHashSet());
        Assert.Subset(b, _clients["b"].Active.ToHashSet());
        Assert.All(_clients.Values, c => Assert.Equal(4, c.Active.Count));
        a = [.. _clients["a"].Active];

        Assert.Equal(-1, (await LeaveAsync(coordinator, "c")).MemberEpoch);
        await SettleAsync(coordinator);
        Assert.Superset(a, _clients["a"].Active.ToHashSet());
        Assert.Equal(12, _clients["a"].Active.Concat(_clients["b"].Active).Distinct().Count());
    }

    [Fact]
    public async Task StandbyTasksAreKeptByAnotherInstanceThanTheActiveOnes()
    {
        await SourceAsync(partitions: 2);
        var coordinator = Coordinator(new StreamsGroupSettings { StandbyReplicas = 1 });
        await JoinAsync(coordinator, "a");
        await JoinAsync(coordinator, "b");
        await SettleAsync(coordinator);

        // Subtopology 0 has no state, so there is nothing to keep a copy of.
        var standby = _clients["a"].Standby.Concat(_clients["b"].Standby).ToList();
        Assert.Equal(["1:0", "1:1"], standby.Order(StringComparer.Ordinal));
        Assert.All(_clients.Values, c => Assert.Empty(c.Standby.Intersect(c.Active)));
    }

    [Fact]
    public async Task WithoutItsSourceTopicTheMemberIsToldAndGetsItsTasksOnceItIsThere()
    {
        var coordinator = Coordinator();

        var joined = await JoinAsync(coordinator, "a");
        var status = Assert.Single(joined.Statuses);
        Assert.Equal(StreamsGroupStatusCode.MissingSourceTopics, status.Code);
        Assert.Contains(Source, status.Detail, StringComparison.Ordinal);
        Assert.Empty(joined.ActiveTasks!);
        Assert.Equal(StreamsGroupPhase.NotReady, Describe(coordinator).Phase);

        await SourceAsync(partitions: 2);
        var next = await BeatAsync(coordinator, "a");
        Assert.Empty(next.Statuses);
        Assert.Equal(["0:0,1", "1:0,1"], Named(next.ActiveTasks));
    }

    [Fact]
    public async Task AnInternalTopicWithOtherPartitionsIsNamed()
    {
        await SourceAsync(partitions: 2);
        await _logManager.CreateTopicAsync(Repartition, 2, cancellationToken: _ct);
        await _logManager.CreateTopicAsync(Changelog, 5, cancellationToken: _ct);

        var status = Assert.Single((await JoinAsync(Coordinator(), "a")).Statuses);

        Assert.Equal(StreamsGroupStatusCode.IncorrectlyPartitionedTopics, status.Code);
        Assert.Contains(Changelog, status.Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AMemberWithAnotherEpochIsFenced()
    {
        await SourceAsync();
        var coordinator = Coordinator();
        var joined = await JoinAsync(coordinator, "a");

        Assert.Equal(StreamsGroupErrorStatus.FencedEpoch, (await SendAsync(coordinator, Beat("a", joined.MemberEpoch + 1))).Error);
        Assert.Equal(StreamsGroupErrorStatus.UnknownMember, (await SendAsync(coordinator, Beat("stranger", 1))).Error);
        Assert.Equal(StreamsGroupErrorStatus.GroupNotFound, (await SendAsync(coordinator, Beat("a", 1) with { GroupId = "other" })).Error);
    }

    [Fact]
    public async Task AMemberWhoseAnswerWasLostGoesOnWithTheEpochBefore()
    {
        await SourceAsync(partitions: 2);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");
        await JoinAsync(coordinator, "b");
        var gaveUp = await BeatAsync(coordinator, "a");
        var owned = _clients["a"].Active.ToList();

        // The answer with the new epoch does not arrive: a asks again with what it had.
        var lost = await SendAsync(coordinator, Beat("a", gaveUp.MemberEpoch) with { ActiveTasks = Tasks(owned), StandbyTasks = [], WarmupTasks = [] });
        Assert.True(lost.MemberEpoch > gaveUp.MemberEpoch);
        var again = await SendAsync(coordinator, Beat("a", gaveUp.MemberEpoch) with { ActiveTasks = Tasks(owned), StandbyTasks = [], WarmupTasks = [] });

        Assert.Equal((StreamsGroupErrorStatus.None, lost.MemberEpoch), (again.Error, again.MemberEpoch));
        Assert.Equal(Named(lost.ActiveTasks), Named(again.ActiveTasks));
        // Without saying what it has, it is fenced.
        Assert.Equal(StreamsGroupErrorStatus.FencedEpoch, (await SendAsync(coordinator, Beat("a", gaveUp.MemberEpoch))).Error);
    }

    [Fact]
    public async Task ASilentMembersTasksGoToTheOthers()
    {
        await SourceAsync(partitions: 2);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");
        await JoinAsync(coordinator, "b");
        await SettleAsync(coordinator);

        _time.Advance(TimeSpan.FromSeconds(30));
        await BeatAsync(coordinator, "a");
        _time.Advance(TimeSpan.FromSeconds(30));
        await coordinator.SweepStaleMembersAsync(_ct);

        Assert.Equal("a", Assert.Single(Describe(coordinator).Members).MemberId);
        await BeatAsync(coordinator, "a");
        Assert.Equal(4, _clients["a"].Active.Count);
        Assert.Equal(StreamsGroupErrorStatus.UnknownMember, (await SendAsync(coordinator, Beat("b", _clients["b"].Epoch))).Error);
    }

    [Fact]
    public async Task AMemberThatDoesNotGiveItsTasksUpInTimeIsRemoved()
    {
        await SourceAsync(partitions: 2);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a", c => c with { RebalanceTimeoutMs = 10_000 });
        await JoinAsync(coordinator, "b");
        await BeatAsync(coordinator, "a");
        var had = _clients["a"].Active.ToList();

        _time.Advance(TimeSpan.FromSeconds(11));
        await BeatAsync(coordinator, "b");

        Assert.Equal("b", Assert.Single(Describe(coordinator).Members).MemberId);
        Assert.Equal(4, _clients["b"].Active.Count);
        Assert.NotEmpty(had);
    }

    [Fact]
    public async Task AStaticMemberThatComesBackGetsItsTasksWithoutARebalance()
    {
        await SourceAsync(partitions: 4);
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a", c => c with { InstanceId = "i-a" });
        await JoinAsync(coordinator, "b", c => c with { InstanceId = "i-b" });
        await SettleAsync(coordinator);
        var (had, epoch) = (_clients["a"].Active.Order(StringComparer.Ordinal).ToList(), Describe(coordinator).GroupEpoch);

        // While it is there, nobody else gets its instance id.
        Assert.Equal(StreamsGroupErrorStatus.UnreleasedInstanceId, (await SendAsync(coordinator, Join("a2") with { InstanceId = "i-a" })).Error);
        Assert.Equal(-2, (await SendAsync(coordinator, Beat("a", -2) with { InstanceId = "i-a" })).MemberEpoch);

        var back = await JoinAsync(coordinator, "a2", c => c with { InstanceId = "i-a", ProcessId = "process-a" });

        Assert.Equal(had, _clients["a2"].Active.Order(StringComparer.Ordinal));
        Assert.Equal((epoch, epoch), (Describe(coordinator).GroupEpoch, back.MemberEpoch));
        Assert.Equal(StreamsGroupErrorStatus.FencedInstanceId, (await SendAsync(coordinator, Beat("a", epoch) with { InstanceId = "i-a" })).Error);
    }

    [Fact]
    public async Task AnotherTopologyIsRefusedAndTheSameInAnotherOrderIsNot()
    {
        await SourceAsync();
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");

        var turned = Topology() with { Subtopologies = [.. Topology().Subtopologies.Reverse()] };
        Assert.Equal(StreamsGroupErrorStatus.None, (await SendAsync(coordinator, Join("b") with { Topology = turned })).Error);
        var other = new StreamsTopology(0, [new StreamsSubtopology("0", [Source])]);
        Assert.Equal(StreamsGroupErrorStatus.InvalidTopologyEpoch, (await SendAsync(coordinator, Join("c") with { Topology = other })).Error);
        Assert.Equal(StreamsGroupErrorStatus.InvalidRequest, (await SendAsync(coordinator, Join("c") with { Topology = other with { Epoch = 1 } })).Error);
        Assert.Equal(2, Describe(coordinator).Members.Count);
    }

    [Fact]
    public async Task ATopologyThatCannotRunIsRefusedAndLeavesNoGroup()
    {
        var coordinator = Coordinator();

        var refused = await SendAsync(coordinator, Join("a") with { Topology = new StreamsTopology(0, [new StreamsSubtopology("0", [])]) });

        Assert.Equal(StreamsGroupErrorStatus.InvalidTopology, refused.Error);
        Assert.Equal(StreamsGroupErrorStatus.GroupNotFound, Describe(coordinator).Error);
    }

    public static TheoryData<string> WrongRequests => new(Wrong.Keys);

    private static readonly Dictionary<string, Func<StreamsHeartbeatCommand>> Wrong = new()
    {
        ["no member id"] = () => Join("") with { MemberId = "" },
        ["no group id"] = () => Join("a") with { GroupId = "" },
        ["a join without a topology"] = () => Join("a") with { Topology = null },
        ["a join without a rebalance timeout"] = () => Join("a") with { RebalanceTimeoutMs = -1 },
        ["a join with tasks"] = () => Join("a") with { ActiveTasks = [new("0", [0])], StandbyTasks = [], WarmupTasks = [] },
        ["one kind of task without the others"] = () => Beat("a", 1) with { ActiveTasks = [] },
        ["a topology in a later heartbeat"] = () => Beat("a", 1) with { Topology = Topology() },
        ["an epoch that is none"] = () => Beat("a", -3),
        ["a static leave without an instance id"] = () => Beat("a", -2),
        ["a pattern as a source"] = () => Join("a") with { Topology = new(0, [new StreamsSubtopology("0", []) { SourceTopicRegex = ["a.*"] }]) },
        ["a copartition group out of range"] = () => Join("a") with { Topology = new(0, [new StreamsSubtopology("0", [Source]) { CopartitionGroups = [new([1], [])] }]) },
    };

    [Theory]
    [MemberData(nameof(WrongRequests))]
    public async Task ARequestTheProtocolDoesNotAllowIsRefused(string what)
    {
        await SourceAsync();
        var coordinator = Coordinator();

        var refused = await SendAsync(coordinator, Wrong[what]());

        Assert.Equal(StreamsGroupErrorStatus.InvalidRequest, refused.Error);
        Assert.False(string.IsNullOrEmpty(refused.ErrorMessage));
        Assert.Equal(StreamsGroupErrorStatus.GroupNotFound, Describe(coordinator).Error);
    }

    [Fact]
    public async Task AShutdownOneMemberAsksForReachesAllUntilTheApplicationHasStopped()
    {
        await SourceAsync();
        var coordinator = Coordinator();
        await JoinAsync(coordinator, "a");
        await JoinAsync(coordinator, "b");

        await SendAsync(coordinator, Beat("a", -1) with { ShutdownApplication = true });
        Assert.Equal(StreamsGroupStatusCode.ShutdownApplication, Assert.Single((await BeatAsync(coordinator, "b")).Statuses).Code);

        await LeaveAsync(coordinator, "b");
        Assert.Empty((await JoinAsync(coordinator, "a")).Statuses);
    }

    [Fact]
    public async Task EveryInstanceIsToldWhoseEndpointHasWhichPartitions()
    {
        await SourceAsync(partitions: 1);
        var coordinator = Coordinator();

        var joined = await JoinAsync(coordinator, "a", c => c with { UserEndpoint = new StreamsEndpoint("host-a", 7070) });

        var endpoint = Assert.Single(joined.PartitionsByUserEndpoint!);
        Assert.Equal(new StreamsEndpoint("host-a", 7070), endpoint.Endpoint);
        Assert.Equal([Repartition, Source], endpoint.Active.Select(t => t.Topic));
        // Who has it is not told again.
        Assert.Null((await SendAsync(coordinator, Beat("a", joined.MemberEpoch) with { EndpointInformationEpoch = joined.EndpointInformationEpoch })).PartitionsByUserEndpoint);
    }

    [Fact]
    public async Task AMemberWithoutTheTagsStandbyTasksGoByIsTold()
    {
        await SourceAsync();
        var coordinator = Coordinator(new StreamsGroupSettings { StandbyReplicas = 1, RackAwareAssignmentTags = ["zone"] });

        Assert.Empty((await JoinAsync(coordinator, "old")).Statuses); // it would throw on the status
        var told = await JoinAsync(coordinator, "new", c => c with { KnowsVersion1 = true });
        Assert.Equal(StreamsGroupStatusCode.MissingClientTags, Assert.Single(told.Statuses).Code);
        Assert.Empty((await JoinAsync(coordinator, "tagged", c => c with { KnowsVersion1 = true, ClientTags = [new("zone", "z1")] })).Statuses);
    }

    [Fact]
    public async Task TheTopologysDescriptionIsAskedForOnceAndGivenOut()
    {
        await SourceAsync();
        var coordinator = Coordinator();
        Assert.True((await JoinAsync(coordinator, "a", c => c with { KnowsVersion1 = true })).TopologyDescriptionRequired);
        var description = new StreamsTopologyDescription(
            [new("0", [new("SOURCE-0", StreamsTopologyNodeType.Source, [Source], null, [], [])])], []);

        Assert.Equal(StreamsGroupErrorStatus.InvalidTopologyEpoch, coordinator.UpdateTopologyDescription(new(Group, "a", 7, description)).Error);
        Assert.Equal(StreamsGroupErrorStatus.UnknownMember, coordinator.UpdateTopologyDescription(new(Group, "b", 0, description)).Error);
        Assert.Equal(StreamsGroupErrorStatus.UnknownMember, coordinator.UpdateTopologyDescription(new("gone", "a", 0, description)).Error);
        Assert.Null(Describe(coordinator).TopologyDescription);
        Assert.Equal(StreamsGroupErrorStatus.None, coordinator.UpdateTopologyDescription(new(Group, "a", 0, description)).Error);

        Assert.Same(description, Describe(coordinator).TopologyDescription);
        Assert.False((await SendAsync(coordinator, Beat("a", _clients["a"].Epoch) with { KnowsVersion1 = true })).TopologyDescriptionRequired);
    }

    [Fact]
    public async Task ACoordinatorThatTakesThePartitionOverGoesOnWithTheGroup()
    {
        await SourceAsync(partitions: 4);
        var first = Coordinator(offsets: await StoreAsync());
        await JoinAsync(first, "a", c => c with { InstanceId = "i-a", UserEndpoint = new("host", 1), ClientTags = [new("zone", "z")] });
        await JoinAsync(first, "b");
        // In the middle of a rebalance: a has been told what to give up.
        await BeatAsync(first, "a");
        var before = Describe(first);

        var next = Coordinator(offsets: await StoreAsync());

        Assert.Equivalent(before, Describe(next), strict: true);
        await SettleAsync(next);
        Assert.Equal((4, 4), (_clients["a"].Active.Count, _clients["b"].Active.Count));
        Assert.Equal(StreamsGroupPhase.Stable, Describe(next).Phase);
    }

    [Fact]
    public async Task ABrokerThatDoesNotLeadTheGroupsPartitionDoesNotServeIt()
    {
        await SourceAsync();
        var store = new OffsetStore(_logManager, new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance), 4, NullLogger<OffsetStore>.Instance);
        var coordinator = Coordinator(offsets: store);

        Assert.Equal(StreamsGroupErrorStatus.NotCoordinator, (await SendAsync(coordinator, Join("a"))).Error);
        Assert.Equal(StreamsGroupErrorStatus.NotCoordinator, Describe(coordinator).Error);
        Assert.Null(_logManager.GetTopicMetadata(Repartition));
    }

    [Fact]
    public async Task OffsetsAreTakenFromWhoHasThePartition()
    {
        await SourceAsync(partitions: 2);
        var offsets = await StoreAsync();
        var streams = Coordinator(offsets: offsets);
        var groups = new ConsumerGroupCoordinator(NullLogger.Instance, offsets, _logManager, streamsCoordinator: streams);
        await JoinAsync(streams, "a");
        var old = _clients["a"].Epoch;
        await JoinAsync(streams, "b");
        await SettleAsync(streams);
        var (kept, lost) = (PartitionOf(_clients["a"].Active), PartitionOf(_clients["b"].Active));

        Assert.Equal(ConsumerGroupErrorStatus.None, await CommitAsync(groups, "a", _clients["a"].Epoch, kept));
        Assert.Equal(ConsumerGroupErrorStatus.None, await CommitAsync(groups, "a", old, kept)); // it had it at that epoch
        Assert.Equal(ConsumerGroupErrorStatus.StaleMemberEpoch, await CommitAsync(groups, "a", old, lost));
        Assert.Equal(ConsumerGroupErrorStatus.StaleMemberEpoch, await CommitAsync(groups, "a", _clients["a"].Epoch + 1, kept));
        Assert.Equal(ConsumerGroupErrorStatus.UnknownMember, await CommitAsync(groups, "stranger", 1, kept));
        Assert.Equal(ConsumerGroupErrorStatus.UnknownMember, await CommitAsync(groups, "", -1, kept));

        int PartitionOf(IEnumerable<string> tasks) => tasks.Where(t => t.StartsWith("0:", StringComparison.Ordinal)).Select(t => t[2] - '0').First();
    }

    [Fact]
    public async Task AGroupIsDeletedWithItsOffsetsOnceNobodyIsInIt()
    {
        await SourceAsync(partitions: 1);
        var offsets = await StoreAsync();
        var streams = Coordinator(offsets: offsets);
        var groups = new ConsumerGroupCoordinator(NullLogger.Instance, offsets, _logManager, streamsCoordinator: streams);
        await JoinAsync(streams, "a");
        Assert.Equal(ConsumerGroupErrorStatus.None, await CommitAsync(groups, "a", _clients["a"].Epoch, 0));

        Assert.Equal(ConsumerGroupErrorStatus.NonEmptyGroup, Assert.Single(await groups.DeleteGroupsAsync([Group], _ct)).Status);
        Assert.Equal(ConsumerGroupErrorStatus.GroupSubscribedToTopic, await DeleteOffsetAsync());
        Assert.Equal(5, offsets.GetCommittedOffset(Group, Source, 0));

        await LeaveAsync(streams, "a");
        // An admin client may set the offsets of an application that is stopped.
        Assert.Equal(ConsumerGroupErrorStatus.None, await CommitAsync(groups, "", -1, 0));
        var listed = Assert.Single(streams.ListGroups(["empty"]));
        Assert.Equal((Group, "streams", "Empty"), (listed.GroupId, listed.GroupType, listed.GroupState));
        Assert.Equal(ConsumerGroupErrorStatus.None, await DeleteOffsetAsync());
        Assert.Equal(ConsumerGroupErrorStatus.None, Assert.Single(await groups.DeleteGroupsAsync([Group], _ct)).Status);

        Assert.Empty(streams.ListGroups(null));
        Assert.Equal(StreamsGroupErrorStatus.GroupNotFound, Describe(Coordinator(offsets: await StoreAsync())).Error);

        async Task<ConsumerGroupErrorStatus> DeleteOffsetAsync() => (await groups.DeleteOffsetsAsync(
            new OffsetDeleteCommand { GroupId = Group, Topics = [new OffsetDeleteTopic { Name = Source, Partitions = [0] }] }, _ct)).Topics[0].Partitions[0].Status;
    }

    // ── The application ─────────────────────────────────────────────────────

    // Lines are split into words, repartitioned by word and counted: two subtopologies, the second with a store.
    private static StreamsTopology Topology() => new(0,
    [
        new StreamsSubtopology("0", [Source]) { RepartitionSinkTopics = [Repartition] },
        new StreamsSubtopology("1", [])
        {
            RepartitionSourceTopics = [new(Repartition, 0, 0, [])],
            StateChangelogTopics = [new(Changelog, 0, 0, [new("cleanup.policy", "compact")])],
        },
    ]);

    private Task SourceAsync(int partitions = 2) => _logManager.CreateTopicAsync(Source, partitions, cancellationToken: _ct);

    private StreamsGroupCoordinator Coordinator(StreamsGroupSettings? settings = null, OffsetStore? offsets = null)
        => new(NullLogger<StreamsGroupCoordinator>.Instance, _logManager, offsets, settings, _time);

    private async Task<OffsetStore> StoreAsync()
    {
        var store = new OffsetStore(_logManager, new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance), 4, NullLogger<OffsetStore>.Instance);
        await store.StartLocalAsync(_ct);
        return store;
    }

    private static StreamsHeartbeatCommand Join(string member) => new()
    {
        GroupId = Group, MemberId = member, MemberEpoch = 0, ClientId = "client", ClientHost = "/127.0.0.1", ProcessId = "process-" + member,
        RebalanceTimeoutMs = 300_000, Topology = Topology(), ActiveTasks = [], StandbyTasks = [], WarmupTasks = [],
    };

    private static StreamsHeartbeatCommand Beat(string member, int epoch) => new() { GroupId = Group, MemberId = member, MemberEpoch = epoch };

    private Task<StreamsHeartbeatResult> SendAsync(StreamsGroupCoordinator coordinator, StreamsHeartbeatCommand command)
        => coordinator.HeartbeatAsync(command, _ct);

    private async Task<StreamsHeartbeatResult> JoinAsync(
        StreamsGroupCoordinator coordinator, string member, Func<StreamsHeartbeatCommand, StreamsHeartbeatCommand>? with = null)
    {
        _clients[member] = new Client();
        return Learn(member, await SendAsync(coordinator, with is null ? Join(member) : with(Join(member))));
    }

    // As the client does after each answer: it says which tasks it has now.
    private async Task<StreamsHeartbeatResult> BeatAsync(StreamsGroupCoordinator coordinator, string member)
    {
        var client = _clients[member];
        return Learn(member, await SendAsync(coordinator,
            Beat(member, client.Epoch) with { ActiveTasks = Tasks(client.Active), StandbyTasks = Tasks(client.Standby), WarmupTasks = [] }));
    }

    private async Task<StreamsHeartbeatResult> LeaveAsync(StreamsGroupCoordinator coordinator, string member)
    {
        _clients.Remove(member);
        return await SendAsync(coordinator, Beat(member, -1));
    }

    private async Task SettleAsync(StreamsGroupCoordinator coordinator)
    {
        for (var i = 0; i < 4; i++)
        {
            foreach (var member in _clients.Keys.ToList())
                await BeatAsync(coordinator, member);
        }
    }

    private StreamsHeartbeatResult Learn(string member, StreamsHeartbeatResult result)
    {
        Assert.True(result.Error == StreamsGroupErrorStatus.None, $"{member}: {result.Error} {result.ErrorMessage}");
        var client = _clients[member];
        client.Epoch = result.MemberEpoch;
        if (result.ActiveTasks is not null)
            (client.Active, client.Standby) = (Single(result.ActiveTasks), Single(result.StandbyTasks));
        return result;
    }

    private async Task<ConsumerGroupErrorStatus> CommitAsync(ConsumerGroupCoordinator groups, string member, int epoch, int partition)
        => (await groups.CommitOffsetsAsync(new OffsetCommitCommand
        {
            GroupId = Group, MemberId = member, GenerationIdOrMemberEpoch = epoch, UseTopicId = false,
            Topics = [new OffsetCommitTopic { Topic = Source, TopicId = Guid.Empty, Partitions = [new OffsetCommitPartition(partition, 5)] }],
        }, _ct)).Topics[0].Partitions[0].Status;

    private static StreamsGroupDescription Describe(StreamsGroupCoordinator coordinator) => Assert.Single(coordinator.Describe([Group]));

    private static List<string> Single(IReadOnlyList<StreamsTaskAssignment>? tasks)
        => [.. (tasks ?? []).SelectMany(t => t.Partitions.Select(p => $"{t.SubtopologyId}:{p}"))];

    private static List<StreamsTaskAssignment> Tasks(IEnumerable<string> single)
        => [.. single.Select(t => t.Split(':')).GroupBy(t => t[0], t => int.Parse(t[1], System.Globalization.CultureInfo.InvariantCulture))
            .Select(g => new StreamsTaskAssignment(g.Key, [.. g]))];

    private static IEnumerable<string> Named(IReadOnlyList<StreamsTaskAssignment>? tasks)
        => (tasks ?? []).Select(t => $"{t.SubtopologyId}:{string.Join(',', t.Partitions)}");

    private static int Count(IReadOnlyList<StreamsTaskAssignment>? tasks) => Single(tasks).Count;

    private sealed class Client
    {
        public int Epoch { get; set; }

        public List<string> Active { get; set; } = [];

        public List<string> Standby { get; set; } = [];
    }

    private sealed class ManualTime : TimeProvider
    {
        private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public void Advance(TimeSpan by) => _now += by;

        public override DateTimeOffset GetUtcNow() => _now;
    }
}
