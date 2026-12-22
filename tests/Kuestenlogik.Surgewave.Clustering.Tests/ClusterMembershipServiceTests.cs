using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// #60 Inc6b — the protocol-neutral membership authority: incarnation-keyed epoch assignment,
/// fence-until-caught-up heartbeats, and the REPLICATION-listener → BrokerNode.ReplicationPort
/// resolution the native controller client depends on.
/// </summary>
public class ClusterMembershipServiceTests
{
    // xunit builds one instance per test, so a clock on the instance is not shared.
    private readonly TestClock _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private (ClusterMembershipService Service, ClusterState State) NewService()
    {
        var config = new ClusteringConfig { BrokerId = 0 };
        var state = new ClusterState();
        var idManager = new ClusterIdManager(config, NullLogger<ClusterIdManager>.Instance);
        var service = new ClusterMembershipService(
            idManager, state, NullLogger<ClusterMembershipService>.Instance, timeProvider: _clock);
        return (service, state);
    }

    // Registration entries commit in order, so the index that becomes an epoch only rises.
    private long _nextLogIndex = 1;

    /// <summary>
    /// Registers a broker the way the cluster does: as a committed metadata-log entry (#171).
    /// </summary>
    /// <remarks>
    /// The entry's index is the epoch for a NEW incarnation, and a re-registration of the same one
    /// keeps the epoch it already has — so the epoch is read back rather than assumed, exactly as
    /// <c>BrokerRegistrationCoordinator</c> does.
    /// </remarks>
    private BrokerRegistrationOutcome Register(ClusterMembershipService service, BrokerRegistrationInput input)
    {
        var endpoints = ClusterMembershipService.ResolveEndpoints(input);
        service.ApplyReplicatedRegistration(
            input.BrokerId, input.IncarnationId, epoch: _nextLogIndex++,
            endpoints.Host, endpoints.Port, input.Rack,
            endpoints.InterBrokerProtocol, endpoints.ReplicationPort);

        service.TryGetBrokerEpoch(input.BrokerId, out var epoch);
        return new BrokerRegistrationOutcome(ClusterRpcStatus.None, epoch);
    }

    /// <summary>Moves the clock forward, then sweeps — the shape every expiry test wants.</summary>
    private IReadOnlyList<int> ExpireAfter(ClusterMembershipService service, TimeSpan elapsed, TimeSpan timeout)
    {
        _clock.Advance(elapsed);
        return service.ExpireStaleSessions(timeout);
    }

    // ClusterId "": a broker that has never joined a cluster, which registration admits (#203).
    private static BrokerRegistrationInput Registration(int brokerId, Guid incarnation, short level = InterBrokerProtocolFeature.Native, int? replicationPort = null)
    {
        var listeners = new List<ListenerSpec> { new("PLAINTEXT", "h", 9092 + brokerId, 0) };
        if (replicationPort is { } rp)
            listeners.Add(new ListenerSpec("REPLICATION", "h", rp, 0));

        return new BrokerRegistrationInput(
            BrokerId: brokerId,
            ClusterId: "",
            IncarnationId: incarnation,
            Listeners: listeners,
            Features: [new FeatureSpec(InterBrokerProtocolFeature.FeatureName, InterBrokerProtocolFeature.KafkaWire, level)],
            Rack: null,
            PreviousBrokerEpoch: -1);
    }

    private ClusterMembershipService NewRaftModeService(ClusterState state)
    {
        var config = new ClusteringConfig { BrokerId = 0 };
        return new ClusterMembershipService(
            new ClusterIdManager(config, NullLogger<ClusterIdManager>.Instance),
            state,
            NullLogger<ClusterMembershipService>.Instance,
            timeProvider: _clock);
    }

    [Fact]
    public void InRaftMode_ABrokerBehindItsOwnRegistrationStaysFenced()
    {
        // Kafka's rule (#160): "we will only unfence a broker when its high watermark has
        // reached its broker registration record". In Raft mode our broker epoch IS the
        // committed index of that registration entry, so the comparison is the same one.
        var state = new ClusterState();
        var service = NewRaftModeService(state);
        service.ApplyReplicatedRegistration(
            brokerId: 1, incarnationId: Guid.NewGuid(), epoch: 42,
            host: "h", port: 9093, rack: null,
            interBrokerProtocol: InterBrokerProtocolFeature.Native, replicationPort: null);

        var outcome = service.Heartbeat(new BrokerHeartbeatInput(
            BrokerId: 1, BrokerEpoch: 42, CurrentMetadataOffset: 41,
            WantFence: false, WantShutDown: false, OfflineLogDirs: []));

        Assert.False(outcome.IsCaughtUp);
        Assert.True(outcome.IsFenced);
    }

    [Fact]
    public void InRaftMode_ABrokerThatReachedItsRegistrationIsUnfenced()
    {
        var state = new ClusterState();
        var service = NewRaftModeService(state);
        service.ApplyReplicatedRegistration(
            brokerId: 1, incarnationId: Guid.NewGuid(), epoch: 42,
            host: "h", port: 9093, rack: null,
            interBrokerProtocol: InterBrokerProtocolFeature.Native, replicationPort: null);

        var outcome = service.Heartbeat(new BrokerHeartbeatInput(
            BrokerId: 1, BrokerEpoch: 42, CurrentMetadataOffset: 42,
            WantFence: false, WantShutDown: false, OfflineLogDirs: []));

        Assert.True(outcome.IsCaughtUp);
        Assert.False(outcome.IsFenced);
    }

    // InPushMode_AnyHeartbeatingBrokerCountsAsCaughtUp was removed with the permissive branch it
    // pinned (#171). Push-mode metadata carried no position, so "behind" was undefined and every
    // heartbeating broker counted as caught up. Metadata is a log now and a broker has a position,
    // so the strict comparison above is the only one.

    [Fact]
    public void ASessionTimeoutBelowTheFloorIsRejected()
    {
        // The trap #123 named: the lifecycle loop is serial — RPC, then delay — over a
        // client with a 10 s request timeout, so at a 3 s interval a slow controller
        // produces an effective interval of 13 s. HeartbeatTimeoutMs is 10 s and belongs
        // to the TCP detector; borrowing it here would expire brokers for being slow.
        var config = new ClusteringConfig
        {
            BrokerId = 0,
            Port = 9092,
            ReplicationPort = 10092,
            HeartbeatIntervalMs = 3000,
            NativeSessionTimeoutMs = 10000,
        };

        var errors = config.Validate();

        Assert.Contains(errors, e => e.Contains(nameof(ClusteringConfig.NativeSessionTimeoutMs), StringComparison.Ordinal));
    }

    [Fact]
    public void TheDefaultSessionTimeoutClearsTheFloor()
    {
        // A default that fails its own validation would be a trap of its own.
        var config = new ClusteringConfig { BrokerId = 0, Port = 9092, ReplicationPort = 10092 };

        Assert.DoesNotContain(
            config.Validate(),
            e => e.Contains(nameof(ClusteringConfig.NativeSessionTimeoutMs), StringComparison.Ordinal));
    }

    /// <summary>Registers broker 1 and heartbeats it into the unfenced, caught-up state.</summary>
    private void RegisterAndUnfence(ClusterMembershipService service, int brokerId, Guid incarnation)
    {
        var outcome = Register(service, Registration(brokerId, incarnation));
        var heartbeat = service.Heartbeat(Beat(brokerId, outcome.BrokerEpoch));
        Assert.False(heartbeat.IsFenced);
    }

    private (ClusterMembershipService Service, TestClock Clock) NewServiceWithDwell(
        ClusterState state, TimeSpan dwell)
    {
        var config = new ClusteringConfig { BrokerId = 0 };
        var service = new ClusterMembershipService(
            new ClusterIdManager(config, NullLogger<ClusterIdManager>.Instance),
            state, NullLogger<ClusterMembershipService>.Instance,
            minFencedDwell: dwell, timeProvider: _clock);
        return (service, _clock);
    }

    /// <summary>
    /// A clock the test moves by hand. TimeProvider is the BCL abstraction for exactly this,
    /// so the service takes one; only the fake is local, since the repository does not
    /// reference Microsoft.Extensions.TimeProvider.Testing (the broker tests hand-rolled
    /// their own for the same reason).
    /// </summary>
    private sealed class TestClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan by) => _now += by;
    }

    [Fact]
    public void TheStartupFenceIsNotHeldBackByTheDwell()
    {
        // The dwell exists against flapping, not against joining. Applying it to the fence
        // a fresh registration starts with would add it to every broker's startup — which
        // is what an earlier version of this did, and what these tests caught.
        var (service, _) = NewServiceWithDwell(new ClusterState(), TimeSpan.FromSeconds(6));
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;

        var first = service.Heartbeat(Beat(1, epoch));

        Assert.False(first.IsFenced);
    }

    [Fact]
    public void AFencedBrokerIsNotUnfencedBeforeTheDwellHasPassed()
    {
        // #161: a fenced broker is left out of metadata pushes, so every crossing of the
        // fence line costs a push to every peer. Without a floor, a broker on a marginal
        // link expires, gets fenced, heartbeats once, unfences, and repeats.
        var (service, clock) = NewServiceWithDwell(new ClusterState(), TimeSpan.FromSeconds(6));
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        service.Heartbeat(Beat(1, epoch));

        clock.Advance(TimeSpan.FromMinutes(5));
        service.ExpireStaleSessions(TimeSpan.FromSeconds(20));
        Assert.True(service.IsKnownFenced(1));

        clock.Advance(TimeSpan.FromSeconds(1));
        var tooSoon = service.Heartbeat(Beat(1, epoch));

        Assert.True(tooSoon.IsFenced);
        Assert.True(service.IsKnownFenced(1));
    }

    [Fact]
    public void AfterTheDwellAGoodHeartbeatUnfences()
    {
        var (service, clock) = NewServiceWithDwell(new ClusterState(), TimeSpan.FromSeconds(6));
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        service.Heartbeat(Beat(1, epoch));

        clock.Advance(TimeSpan.FromMinutes(5));
        service.ExpireStaleSessions(TimeSpan.FromSeconds(20));

        clock.Advance(TimeSpan.FromSeconds(7));
        var afterDwell = service.Heartbeat(Beat(1, epoch));

        Assert.False(afterDwell.IsFenced);
        Assert.False(service.IsKnownFenced(1));
    }

    [Fact]
    public void WithoutADwellTheOldBehaviourIsUnchanged()
    {
        // The default is no dwell, so nothing that does not configure one changes — which is
        // what keeps every other test in this file meaning what it did.
        var (service, clock) = NewServiceWithDwell(new ClusterState(), TimeSpan.Zero);
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        service.Heartbeat(Beat(1, epoch));

        clock.Advance(TimeSpan.FromMinutes(5));
        service.ExpireStaleSessions(TimeSpan.FromSeconds(20));

        clock.Advance(TimeSpan.FromMilliseconds(1));
        Assert.False(service.Heartbeat(Beat(1, epoch)).IsFenced);
    }

    [Fact]
    public void AReconnectDuringTheDwellDoesNotRestartIt()
    {
        // BrokerLifecycleLoop re-registers after any transient heartbeat failure, with a
        // stable incarnation id. If that reset the dwell clock, a flapping broker would
        // reset its way out of the very rule meant to catch it.
        var (service, clock) = NewServiceWithDwell(new ClusterState(), TimeSpan.FromSeconds(6));
        var incarnation = Guid.NewGuid();
        var epoch = Register(service, Registration(1, incarnation)).BrokerEpoch;
        service.Heartbeat(Beat(1, epoch));

        clock.Advance(TimeSpan.FromMinutes(5));
        service.ExpireStaleSessions(TimeSpan.FromSeconds(20));

        clock.Advance(TimeSpan.FromSeconds(3));
        Register(service, Registration(1, incarnation));   // same incarnation, mid-dwell

        clock.Advance(TimeSpan.FromSeconds(4));           // 7 s total since fencing
        Assert.False(service.Heartbeat(Beat(1, epoch)).IsFenced);
    }

    /// <summary>
    /// A heartbeat from a broker that has consumed the log up to its own registration entry —
    /// which is what "caught up" means since the epoch became that entry's index (#171).
    /// </summary>
    private static BrokerHeartbeatInput Beat(int brokerId, long epoch) => new(
        BrokerId: brokerId, BrokerEpoch: epoch, CurrentMetadataOffset: epoch,
        WantFence: false, WantShutDown: false, OfflineLogDirs: []);

    [Fact]
    public void TheFenceStateOfABrokerIsWhatTheMetadataLogSays()
    {
        // Known to the controller alone, and there only for brokers that had sent it a heartbeat (#320): every
        // other broker held every registered broker to be fenced.
        var (service, _) = NewService();
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        Assert.True(service.IsKnownFenced(1));

        service.ApplyReplicatedFence(1, epoch, fenced: false);
        Assert.False(service.IsKnownFenced(1));

        service.ApplyReplicatedFence(1, epoch, fenced: true);
        Assert.True(service.IsKnownFenced(1));

        // A decision about the registration before: the broker has re-registered since, and starts fenced.
        var next = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        service.ApplyReplicatedFence(1, epoch, fenced: false);
        Assert.True(service.IsKnownFenced(1));
        service.ApplyReplicatedFence(1, next, fenced: false);
        Assert.False(service.IsKnownFenced(1));
    }

    [Fact]
    public void WhatABrokerDecidesAboutAFenceIsToldWithTheRegistrationsEpoch()
    {
        var (service, _) = NewService();
        var decided = new List<(int BrokerId, long Epoch, bool Fenced)>();
        service.FenceChanged += (brokerId, epoch, fenced) => decided.Add((brokerId, epoch, fenced));
        var epoch = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;

        service.Heartbeat(Beat(1, epoch));
        ExpireAfter(service, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(20));

        Assert.Equal([(1, epoch, false), (1, epoch, true)], decided);

        // What comes from the log is no decision of this broker's, and is not told again.
        service.ApplyReplicatedFence(1, epoch, fenced: false);
        Assert.Equal(2, decided.Count);
    }

    [Fact]
    public void OnlyTheControllerLetsASessionRunOut_AndNotItsOwn()
    {
        // A broker that is not the controller hears no heartbeat and would fence every broker it knows; the
        // controller sends itself none.
        var (service, _) = NewService();
        var isController = false;
        service.SetAuthority(localBrokerId: 1, () => isController);
        foreach (var brokerId in new[] { 1, 2 })
            service.ApplyReplicatedFence(brokerId, Register(service, Registration(brokerId, Guid.NewGuid())).BrokerEpoch, fenced: false);

        Assert.Empty(ExpireAfter(service, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(20)));
        Assert.False(service.IsKnownFenced(2));

        isController = true;
        Assert.Equal([2], ExpireAfter(service, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(20)));
        Assert.False(service.IsKnownFenced(1));
    }

    [Fact]
    public void ABrokerThatBecomesTheControllerGivesTheBrokersItKnowsASessionFromThen()
    {
        // It learned long ago that they are unfenced. Measured from then, its first sweep fenced the whole cluster.
        var (service, _) = NewService();
        service.SetAuthority(localBrokerId: 1, () => true);
        service.ApplyReplicatedFence(2, Register(service, Registration(2, Guid.NewGuid())).BrokerEpoch, fenced: false);
        _clock.Advance(TimeSpan.FromHours(1));

        service.RestartSessions();

        Assert.Empty(ExpireAfter(service, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(20)));
        Assert.Equal([2], ExpireAfter(service, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public void AnEntryOfTheLogDoesNotTakeBackANewerDecisionOfTheController()
    {
        // The controller's record changes with the heartbeat, its entry is applied later (#336): the fence, applied
        // after the broker had been unfenced again, fenced it for as long as the second entry took.
        var (service, _) = NewService();
        service.SetAuthority(localBrokerId: 1, () => true);
        var epoch = Register(service, Registration(2, Guid.NewGuid())).BrokerEpoch;
        service.ApplyReplicatedFence(2, epoch, fenced: false);
        var decided = new List<bool>();
        var applied = new List<bool>();
        service.FenceChanged += (_, _, fenced) => decided.Add(fenced);
        service.FenceApplied += (_, fenced) => applied.Add(fenced);

        service.Heartbeat(new BrokerHeartbeatInput(2, epoch, epoch, WantFence: true, WantShutDown: false, OfflineLogDirs: []));
        _clock.Advance(TimeSpan.FromMinutes(1));
        service.Heartbeat(new BrokerHeartbeatInput(2, epoch, epoch, WantFence: false, WantShutDown: false, OfflineLogDirs: []));
        Assert.Equal([true, false], decided);

        service.ApplyReplicatedFence(2, epoch, fenced: true);
        Assert.False(service.IsBrokerFenced(2));
        Assert.Empty(applied);

        service.ApplyReplicatedFence(2, epoch, fenced: false);
        Assert.False(service.IsBrokerFenced(2));
        Assert.Equal([false], applied);
    }

    [Fact]
    public void ADecisionThatWasNotWrittenHoldsNoLaterEntryBack()
    {
        var (service, _) = NewService();
        var isController = true;
        service.SetAuthority(localBrokerId: 1, () => isController);
        var epoch = Register(service, Registration(2, Guid.NewGuid())).BrokerEpoch;
        service.ApplyReplicatedFence(2, epoch, fenced: false);
        void Decide(bool fence)
        {
            _clock.Advance(TimeSpan.FromMinutes(1));
            service.Heartbeat(new BrokerHeartbeatInput(2, epoch, epoch, WantFence: fence, WantShutDown: false, OfflineLogDirs: []));
        }

        // The log did not take the first: the second one's entry is the only one there will be.
        Decide(fence: true);
        service.FenceNotWritten(2, epoch);
        Decide(fence: false);
        service.ApplyReplicatedFence(2, epoch, fenced: true);
        Assert.True(service.IsBrokerFenced(2));

        // Nor do decisions of a controller that has lost the office stand against its successor's.
        Decide(fence: false);
        Decide(fence: true);
        isController = false;
        service.ApplyReplicatedFence(2, epoch, fenced: false);
        Assert.False(service.IsBrokerFenced(2));
    }

    [Fact]
    public void ExpireStaleSessions_FencesABrokerThatWentSilent()
    {
        // #123: the native path was purely request-driven. It learned that a broker exists
        // and never that one stopped — a silent broker stayed registered, unfenced and
        // holding a valid epoch, and went into every metadata push as live.
        var (service, _) = NewService();
        RegisterAndUnfence(service, 1, Guid.NewGuid());

        // The clock is a parameter precisely so this is an assertion rather than a wait.
        var expired = ExpireAfter(service, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(20));

        Assert.Equal([1], expired);
        Assert.True(service.IsKnownFenced(1));
    }

    [Fact]
    public void ExpireStaleSessions_LeavesABrokerHeardFromRecently()
    {
        var (service, _) = NewService();
        RegisterAndUnfence(service, 1, Guid.NewGuid());

        var expired = ExpireAfter(service, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(20));

        Assert.Empty(expired);
        Assert.False(service.IsKnownFenced(1));
    }

    [Fact]
    public void AHeartbeatRefreshesTheSession()
    {
        // The record had no timestamp at all, so a received heartbeat was indistinguishable
        // from its absence the moment the call returned. This is the difference.
        var (service, _) = NewService();
        var incarnation = Guid.NewGuid();
        RegisterAndUnfence(service, 1, incarnation);

        var epoch = Register(service, Registration(1, incarnation)).BrokerEpoch;
        service.Heartbeat(Beat(1, epoch));

        Assert.Empty(ExpireAfter(service, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public void ReRegisteringTheSameIncarnationDoesNotReFenceACaughtUpBroker()
    {
        // The latent defect #123 warned about, which session expiry would have made sharp:
        // Register wrote IsFenced = true outside the branch that keeps the epoch, and
        // BrokerLifecycleLoop re-registers with a STABLE incarnation id after any transient
        // heartbeat failure. So every network hiccup fenced a fully caught-up broker.
        var (service, _) = NewService();
        var incarnation = Guid.NewGuid();
        RegisterAndUnfence(service, 1, incarnation);

        Register(service, Registration(1, incarnation));

        Assert.False(service.IsKnownFenced(1));
    }

    [Fact]
    public void ARestartedBrokerStartsFenced()
    {
        // The other half of the same branch: a NEW incarnation is a restarted broker and
        // must start fenced until it catches up. Keeping the fence state would be the
        // opposite bug.
        var (service, _) = NewService();
        RegisterAndUnfence(service, 1, Guid.NewGuid());

        Register(service, Registration(1, Guid.NewGuid()));

        Assert.True(service.IsKnownFenced(1));
    }

    [Fact]
    public void AnUnregisteredBrokerIsNotKnownFenced()
    {
        // IsBrokerFenced answers "fenced" for a broker it has never heard of, which is
        // right for "may this broker act" and wrong for "leave it out of the metadata
        // push": the native path registers followers only, on the controller only, so
        // filtering on it would have emptied the push instead of trimming it.
        var (service, _) = NewService();

        Assert.True(service.IsBrokerFenced(42));
        Assert.False(service.IsKnownFenced(42));
    }

    [Fact]
    public void ApplyReplicatedRemoval_ForgetsBothTheRegistrationAndTheNode()
    {
        // #129: registration had no opposite. _registrations was written and never removed
        // from, so a decommissioned broker stayed in the cluster metadata — and, through the
        // replicated log, stayed there for the cluster, not just for one process.
        var (service, state) = NewService();
        var incarnation = Guid.NewGuid();
        Register(service, Registration(1, incarnation));

        Assert.NotNull(state.GetBroker(1));

        service.ApplyReplicatedRemoval(1);

        // Both halves, because leaving either is what "still in the metadata" was made of.
        Assert.Null(state.GetBroker(1));

        // The epoch bookkeeping is gone too: a heartbeat from the removed broker is answered
        // as unregistered rather than from a record no longer visible in cluster state.
        var outcome = service.Heartbeat(new BrokerHeartbeatInput(
            BrokerId: 1, BrokerEpoch: 1, CurrentMetadataOffset: 0, WantFence: false, WantShutDown: false, OfflineLogDirs: []));
        Assert.Equal(ClusterRpcStatus.BrokerNotAvailable, outcome.Status);
    }

    [Fact]
    public void ApplyReplicatedRemoval_IsIdempotent()
    {
        // A committed entry is applied more than once: on replay after a restart, and by a
        // follower catching up. Removing what is already gone must not throw or report
        // differently — refusing an unknown broker is the proposer's job, not the apply's.
        var (service, state) = NewService();
        Register(service, Registration(1, Guid.NewGuid()));

        service.ApplyReplicatedRemoval(1);
        service.ApplyReplicatedRemoval(1);
        service.ApplyReplicatedRemoval(99);

        Assert.Null(state.GetBroker(1));
        Assert.Null(state.GetBroker(99));
    }

    [Fact]
    public void ARemovedBrokerCanRegisterAgain()
    {
        // Decommission then re-commission with the same id. The re-registration mints a fresh
        // epoch rather than colliding with the forgotten one, which is the property that makes
        // removal safe to use on a broker whose id will be reused.
        var (service, state) = NewService();
        Register(service, Registration(1, Guid.NewGuid()));
        service.ApplyReplicatedRemoval(1);

        var outcome = Register(service, Registration(1, Guid.NewGuid()));

        Assert.Equal(ClusterRpcStatus.None, outcome.Status);
        Assert.NotNull(state.GetBroker(1));
    }

    [Fact]
    public void Register_AssignsMonotonicEpochsAndStoresBroker()
    {
        var (service, state) = NewService();

        var r1 = Register(service, Registration(1, Guid.NewGuid(), replicationPort: 10999));
        var r2 = Register(service, Registration(2, Guid.NewGuid()));

        Assert.Equal(ClusterRpcStatus.None, r1.Status);
        Assert.Equal(ClusterRpcStatus.None, r2.Status);
        Assert.True(r2.BrokerEpoch > r1.BrokerEpoch);

        var node1 = state.GetBroker(1)!;
        Assert.Equal(10999, node1.ReplicationPort);                     // from the REPLICATION listener
        Assert.Equal(InterBrokerProtocolFeature.Native, node1.InterBrokerProtocol);
        Assert.Equal(9093, node1.Port);                                 // client listener 9092+1
    }

    [Fact]
    public void Reregister_SameIncarnation_KeepsEpoch()
    {
        var (service, _) = NewService();
        var incarnation = Guid.NewGuid();

        var first = Register(service, Registration(1, incarnation));
        var again = Register(service, Registration(1, incarnation));

        Assert.Equal(first.BrokerEpoch, again.BrokerEpoch);
    }

    [Fact]
    public void Reregister_NewIncarnation_AssignsFreshEpoch()
    {
        var (service, _) = NewService();

        var first = Register(service, Registration(1, Guid.NewGuid()));
        var restarted = Register(service, Registration(1, Guid.NewGuid())); // restart → new incarnation

        Assert.True(restarted.BrokerEpoch > first.BrokerEpoch);
    }

    // ── #72 Inc4: composed epochs are monotone across controller failover ───────────────────────

    [Fact]
    public void ControllerEpochStore_RoundTrips_AndTreatsMissingOrGarbageAsZero()
    {
        var dataDir = Path.Combine(Path.GetTempPath(), $"surgewave-test-{Guid.NewGuid():N}");
        try
        {
            var store = new ControllerEpochStore(dataDir, NullLogger<ControllerEpochStore>.Instance);
            Assert.Equal(0, store.Load()); // missing file

            store.Save(42);
            Assert.Equal(42, store.Load());

            Directory.CreateDirectory(dataDir);
            File.WriteAllText(Path.Combine(dataDir, "controller.epoch"), "not-a-number");
            Assert.Equal(0, store.Load()); // garbage reads as 0, never throws
        }
        finally
        {
            try { Directory.Delete(dataDir, recursive: true); } catch (IOException) { }
        }
    }

    [Fact]
    public void ControllerEpochStore_Save_NeverRegressesTheHighWater()
    {
        var dataDir = Path.Combine(Path.GetTempPath(), $"surgewave-test-{Guid.NewGuid():N}");
        try
        {
            var store = new ControllerEpochStore(dataDir, NullLogger<ControllerEpochStore>.Instance);
            store.Save(5);
            Assert.Equal(5, store.Load());

            // A LOWER Save must NOT clobber the floor. This is the snapshot-restore path (Clear()
            // resets the in-memory controller epoch to 0, then BecomeController mints epoch 1 and
            // fires Save(1)) and the out-of-order election-vs-push race — a blind overwrite here would
            // prime a restart below the true maximum and re-mint duplicate broker epochs.
            store.Save(3);
            Assert.Equal(5, store.Load());

            // The floor ON DISK (not just this instance's memory) stayed at 5 — a fresh store, as a
            // process restart creates, still reads 5.
            Assert.Equal(5, new ControllerEpochStore(dataDir, NullLogger<ControllerEpochStore>.Instance).Load());

            // A strictly higher Save still advances.
            store.Save(9);
            Assert.Equal(9, store.Load());
        }
        finally
        {
            try { Directory.Delete(dataDir, recursive: true); } catch (IOException) { }
        }
    }

    // The four composed-mint tests that stood here went with the mint (#171): a broker epoch is the
    // committed index of its registration entry, so monotonicity comes from the log rather than from
    // folding a reign epoch with a per-reign counter and a node-local high-water file.

    [Fact]
    public void Heartbeat_WithPreFailoverEpoch_IsFencedUntilReRegistration()
    {
        var (service, state) = NewService();

        // Pre-failover epoch, held by a broker that survived the controller change.
        var stale = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;

        // The broker restarts and re-registers under the new reign (new incarnation, higher epoch).
        state.BecomeController(0);
        var fresh = Register(service, Registration(1, Guid.NewGuid())).BrokerEpoch;
        Assert.True(fresh > stale);

        // A heartbeat still carrying the pre-failover epoch is fenced — the lifecycle loop's
        // re-register self-heal path — while the fresh epoch heartbeats fine.
        Assert.Equal(ClusterRpcStatus.StaleBrokerEpoch, service.Heartbeat(new BrokerHeartbeatInput(1, stale, 0, false, false, [])).Status);
        Assert.Equal(ClusterRpcStatus.None, service.Heartbeat(new BrokerHeartbeatInput(1, fresh, 0, false, false, [])).Status);
    }

    [Fact]
    public void Register_WithoutReplicationListener_DerivesReplicationPortFromClientPort()
    {
        var (service, state) = NewService();

        Register(service, Registration(3, Guid.NewGuid())); // no REPLICATION listener

        // Client port 9092+3 = 9095, replication defaults to +1000.
        Assert.Equal(9095 + 1000, state.GetBroker(3)!.ReplicationPort);
    }

    [Fact]
    public void Heartbeat_UnknownBroker_IsBrokerNotAvailable()
    {
        var (service, _) = NewService();

        var outcome = service.Heartbeat(new BrokerHeartbeatInput(99, 1, 0, false, false, []));

        Assert.Equal(ClusterRpcStatus.BrokerNotAvailable, outcome.Status);
        Assert.True(outcome.IsFenced);
    }

    [Fact]
    public void Heartbeat_StaleEpoch_IsStaleBrokerEpoch()
    {
        var (service, _) = NewService();
        var reg = Register(service, Registration(1, Guid.NewGuid()));

        var outcome = service.Heartbeat(new BrokerHeartbeatInput(1, reg.BrokerEpoch + 99, 0, false, false, []));

        Assert.Equal(ClusterRpcStatus.StaleBrokerEpoch, outcome.Status);
    }

    [Fact]
    public void Heartbeat_CaughtUp_Unfences()
    {
        var (service, _) = NewService();
        var reg = Register(service, Registration(1, Guid.NewGuid()));
        Assert.True(service.IsBrokerFenced(1)); // starts fenced

        // A heartbeat that has reached this broker's own registration entry unfences it.
        var outcome = service.Heartbeat(Beat(1, reg.BrokerEpoch));

        Assert.Equal(ClusterRpcStatus.None, outcome.Status);
        Assert.True(outcome.IsCaughtUp);
        Assert.False(outcome.IsFenced);
        Assert.False(service.IsBrokerFenced(1));
    }

    [Fact]
    public void Register_NativePeer_RaisesFinalizedLevel()
    {
        var (service, state) = NewService();

        Register(service, Registration(1, Guid.NewGuid(), level: InterBrokerProtocolFeature.Native));
        Assert.Equal(InterBrokerProtocolFeature.Native, state.FinalizedInterBrokerProtocol);

        // A KafkaWire peer joining drops the finalized MIN back to KafkaWire.
        Register(service, Registration(2, Guid.NewGuid(), level: InterBrokerProtocolFeature.KafkaWire));
        Assert.Equal(InterBrokerProtocolFeature.KafkaWire, state.FinalizedInterBrokerProtocol);
    }
}
