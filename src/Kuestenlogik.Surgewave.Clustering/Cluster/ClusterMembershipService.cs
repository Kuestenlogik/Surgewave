using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// #60 Inc6b — the protocol-neutral cluster-membership authority: the owner of native broker
/// registration state (incarnation-keyed epochs, fence-until-caught-up). It is the authority for the
/// NATIVE inter-broker join path — the only registration mechanism driven from inside the cluster
/// today (<see cref="BrokerLifecycleLoop"/> is the only broker-side sender). It lets the finalized
/// inter-broker protocol level rise as native brokers join.
/// <para>
/// Lives in <c>Clustering</c> (no Protocol.Kafka dependency) so a broker without the Kafka plugin can
/// run it. Inputs/outcomes are the neutral <see cref="BrokerRegistrationInput"/> /
/// <see cref="BrokerHeartbeatInput"/> records; the wire codecs stay in their respective handlers.
/// </para>
/// <para>
/// #72 Inc2 — this service is the SINGLE registration authority for BOTH wires: the Kafka-wire
/// <c>ClusterMembershipHandler</c> (ApiKey 62/63) is a pure codec delegating here, so a broker
/// registered over either wire heartbeats coherently over the other (one epoch counter, one store).
/// Note the asymmetry the unification creates: the native RPC path is controller-gated (and owns
/// the finalized-level gate-flip epoch bump, see <c>ClusterStateInterBrokerService</c>), while the
/// Kafka path is deliberately un-gated for rolling-upgrade parity — so ANY broker answering
/// ApiKey 62 writes this store, and an external client reaching the controller's Kafka port can
/// re-mint a natively-registered broker's epoch (fence/re-register churn; bounded today because
/// epochs gate only the self-healing heartbeat loop). Gate/authz for the Kafka path is a tracked
/// #72 follow-up and MUST land before fencing/epochs gate real traffic.
/// </para>
/// <para>
/// <b>Epoch scheme (#171):</b> a broker epoch IS the committed index of its registration entry in
/// the metadata log — durable, replicated and strictly monotone across failover and restarts, which
/// is KRaft's scheme. It replaced a node-local composed mint that was only ever an approximation of
/// this, and that made "is this broker caught up" unanswerable for every broker but the controller:
/// the comparison is against the index of the broker's own registration, and a minted epoch is not
/// an index.
/// </para>
/// </summary>
public sealed partial class ClusterMembershipService
{
    private const string ReplicationListenerName = "REPLICATION";

    private readonly ClusterIdManager? _clusterIdManager;
    private readonly ClusterState _clusterState;
    private readonly TimeSpan _minFencedDwell;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ClusterMembershipService> _logger;

    private readonly ConcurrentDictionary<int, BrokerRegistrationRecord> _registrations = new();

    // Guards the registration store, so two concurrent registrations for the same broker cannot
    // interleave their read-decide-write.
    private readonly Lock _epochLock = new();

    /// <param name="clusterIdManager">
    /// Takes over the cluster's id from the metadata log; null where no broker stands behind this, as where a snapshot of
    /// the log is made.
    /// </param>
    /// <param name="clusterState">The state of the cluster.</param>
    /// <param name="logger">Receives what is worth logging.</param>
    /// <param name="minFencedDwell">How long a broker stays fenced at least.</param>
    /// <param name="timeProvider">The clock, the one of the system by default.</param>
    public ClusterMembershipService(
        ClusterIdManager? clusterIdManager,
        ClusterState clusterState,
        ILogger<ClusterMembershipService> logger,
        TimeSpan? minFencedDwell = null,
        TimeProvider? timeProvider = null)
    {
        _minFencedDwell = minFencedDwell ?? TimeSpan.Zero;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _clusterIdManager = clusterIdManager;
        _clusterState = clusterState;
        _logger = logger;
    }

    /// <summary>
    /// Whether a broker announcing <paramref name="clusterId"/> may join this cluster, checked against the id in the
    /// metadata log before a registration is proposed, so a wrong one never commits an entry (#203).
    /// </summary>
    /// <returns>
    /// <see cref="ClusterRpcStatus.None"/> for this cluster's id, and for none: a broker that has never joined a
    /// cluster carries no id, and adopts this one from the log. <see cref="ClusterRpcStatus.InconsistentClusterId"/>
    /// for another cluster's, as Kafka's controller answers. <see cref="ClusterRpcStatus.BrokerNotAvailable"/> while
    /// the controller has not committed the id yet: the broker retries.
    /// </returns>
    public ClusterRpcStatus CheckClusterId(string clusterId)
    {
        var committed = _clusterState.ClusterId;
        if (committed is null)
            return ClusterRpcStatus.BrokerNotAvailable;
        if (clusterId.Length == 0 || string.Equals(clusterId, committed, StringComparison.Ordinal))
            return ClusterRpcStatus.None;
        return ClusterRpcStatus.InconsistentClusterId;
    }

    /// <summary>
    /// Applies a committed cluster id (#203): the first one in the log is the cluster's, and this broker adopts it.
    /// </summary>
    public void ApplyReplicatedClusterId(string clusterId)
    {
        if (!_clusterState.TrySetClusterId(clusterId))
        {
            LogSecondClusterIdIgnored(clusterId, _clusterState.ClusterId!);
            return;
        }

        _clusterIdManager?.Adopt(clusterId);
    }

    /// <summary>
    /// The endpoints and protocol level a registration advertises, as the metadata-log entry needs
    /// them (#171).
    /// </summary>
    /// <remarks>
    /// The client listener explicitly skips REPLICATION, which is the inter-broker endpoint, and the
    /// replication listener is resolved separately (#60 Inc5). Extracted so the proposer and the
    /// apply cannot drift into reading a listener set differently.
    /// </remarks>
    public static BrokerEndpoints ResolveEndpoints(BrokerRegistrationInput input)
    {
        ListenerSpec? clientListener = null;
        ListenerSpec? replicationListener = null;
        var further = new List<ListenerSpec>();
        foreach (var l in input.Listeners)
        {
            if (IsReplication(l))
                replicationListener ??= l;
            else if (clientListener is null)
                clientListener = l;
            else
                further.Add(l);
        }

        clientListener ??= input.Listeners.Count > 0 ? input.Listeners[0] : null;

        return new BrokerEndpoints(
            clientListener?.Host ?? "localhost",
            clientListener?.Port ?? 9092,
            InterBrokerProtocolFeature.LevelFrom(input.Features),
            replicationListener?.Port,
            further);
    }

    /// <summary>
    /// The epoch recorded for a broker, or <c>false</c> when it has no registration.
    /// </summary>
    /// <remarks>
    /// Read after a registration entry commits, rather than taking the entry's index: the index is
    /// the epoch only for a NEW incarnation. A broker re-registering after a transient failure keeps
    /// the epoch it already has, and handing it the new index would fence it for a hiccup.
    /// </remarks>
    public bool TryGetBrokerEpoch(int brokerId, out long epoch)
    {
        if (_registrations.TryGetValue(brokerId, out var registration))
        {
            epoch = registration.BrokerEpoch;
            return true;
        }

        epoch = -1;
        return false;
    }

    /// <summary>
    /// #72 Inc5 — apply a Raft-REPLICATED broker registration on log commit/replay. The
    /// <paramref name="epoch"/> is the committed log index: durable, replicated and strictly monotone
    /// across failover and restarts (KRaft parity), so Raft mode does not use the node-local composed
    /// mint. Idempotent: replaying the same incarnation keeps the recorded epoch; a re-registration
    /// (new incarnation, committed at a higher index) advances to it. Merges into cluster state via
    /// <c>ClusterState.UpdateBroker</c> — never an AddBroker-clobber — preserving a previously
    /// discovered replication port when this entry advertised none.
    /// </summary>
    public void ApplyReplicatedRegistration(
        int brokerId, Guid incarnationId, long epoch, string host, int port, string? rack,
        short interBrokerProtocol, int? replicationPort, Guid directoryId = default,
        IReadOnlyList<ListenerSpec>? listeners = null)
    {
        long recordedEpoch;
        lock (_epochLock)
        {
            var existing = _registrations.TryGetValue(brokerId, out var r) ? r : null;
            // Same incarnation = an idempotent re-apply of the same committed entry: keep the recorded
            // epoch AND fence state (a duplicate apply must not disturb a caught-up broker). A new
            // incarnation = a re-registration committed at a higher index: adopt that index as the
            // epoch and start fenced (a re-registering broker is not yet caught up).
            var sameIncarnation = existing is not null && existing.IncarnationId == incarnationId;
            recordedEpoch = sameIncarnation ? existing!.BrokerEpoch : epoch;

            _registrations[brokerId] = new BrokerRegistrationRecord
            {
                BrokerId = brokerId,
                IncarnationId = incarnationId,
                BrokerEpoch = recordedEpoch,
                IsFenced = sameIncarnation ? existing!.IsFenced : true,
                // A failed log directory stays failed for the incarnation that reported it (#162); a new incarnation
                // is a restarted broker, which Kafka also takes as the only way back.
                OfflineLogDirs = sameIncarnation ? existing!.OfflineLogDirs : [],
            };
        }

        _clusterState.UpdateBroker(
            brokerId,
            NewBrokerNode(brokerId, host, port, rack, interBrokerProtocol, replicationPort, existingReplicationPort: null)
                with { DirectoryId = directoryId, Listeners = listeners ?? [] },
            known => NewBrokerNode(
                brokerId, host, port, rack, interBrokerProtocol, replicationPort,
                existingReplicationPort: known.HasExplicitReplicationPort ? known.ReplicationPort : null)
                // A registration that names no directory leaves the one that is known.
                with { DirectoryId = directoryId != Guid.Empty ? directoryId : known.DirectoryId, Listeners = listeners ?? [] });

        LogReplicatedRegistration(brokerId, recordedEpoch, host, port, interBrokerProtocol);
        RegistrationApplied?.Invoke(brokerId, incarnationId);
    }

    /// <summary>
    /// Raised when a broker's registration from the metadata log has been applied here, with the broker's id and the
    /// incarnation that registered: the cluster state of this broker holds it from then on (#271).
    /// </summary>
    public event Action<int, Guid>? RegistrationApplied;

    /// <summary>The registrations known here, by broker id.</summary>
    internal IReadOnlyList<(int BrokerId, Guid IncarnationId, long BrokerEpoch, bool IsFenced)> Registrations()
    {
        lock (_epochLock)
        {
            return [.. _registrations.Values.OrderBy(r => r.BrokerId).Select(r => (r.BrokerId, r.IncarnationId, r.BrokerEpoch, r.IsFenced))];
        }
    }

    /// <summary>The incarnation <paramref name="brokerId"/> is registered with here, if it is registered.</summary>
    public bool TryGetIncarnation(int brokerId, out Guid incarnationId)
    {
        if (_registrations.TryGetValue(brokerId, out var registration))
        {
            incarnationId = registration.IncarnationId;
            return true;
        }

        incarnationId = default;
        return false;
    }

    /// <summary>
    /// Forgets a broker: the counterpart to <see cref="ApplyReplicatedRegistration"/>, applied from
    /// a committed <c>BrokerRemoved</c> entry (#129).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Registration had no opposite. <c>_registrations</c> was written by <c>Register</c> and by the
    /// replicated apply and never removed from, so a decommissioned broker stayed in the cluster
    /// metadata for the lifetime of the process — and, through the replicated log, of the cluster.
    /// The neighbouring pieces each solved something else: <c>RaftConfiguration.RemoveVoter</c>
    /// removes the voter, <c>ReassignmentPlanner.GenerateDecommissionPlan</c> moves the partitions.
    /// Nothing forgot the identity.
    /// </para>
    /// <para>
    /// Both halves of the record go together, exactly as the registration writes both: the epoch
    /// bookkeeping here and the node in cluster state. Leaving either behind is what "still in the
    /// metadata" was made of.
    /// </para>
    /// <para>
    /// Idempotent, because a committed entry may be applied more than once — on replay after a
    /// restart, or by a follower catching up. Removing what is already gone is not an error here;
    /// refusing an unknown broker is the *proposer's* job, so that a mistyped id fails at the admin
    /// surface instead of committing an entry that does nothing.
    /// </para>
    /// </remarks>
    public void ApplyReplicatedRemoval(int brokerId)
    {
        bool wasRegistered;
        lock (_epochLock)
        {
            wasRegistered = _registrations.TryRemove(brokerId, out _);
        }

        _clusterState.RemoveBroker(brokerId);
        LogReplicatedRemoval(brokerId, wasRegistered);
    }

    /// <summary>
    /// Fences every registered broker that has not been heard from within
    /// <paramref name="timeout"/>, and returns their ids (#123).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The native registration path was purely request-driven: it learned about a broker
    /// when the broker spoke and never noticed when it stopped. A silent broker stayed
    /// registered, unfenced and holding a valid epoch.
    /// </para>
    /// <para>
    /// Fenced, not deregistered. A silent broker may be partitioned rather than gone, and
    /// coming back has to be cheap — the next heartbeat clears the fence. Forgetting the
    /// identity is a deliberate, guarded act with its own path (#129), not something a
    /// timer should do on a broker's behalf.
    /// </para>
    /// <para>
    /// The clock comes from an injected <see cref="TimeProvider"/>, so expiry can be tested
    /// at the boundary rather than by waiting for it, and one reading is taken per sweep so
    /// it cannot disagree with itself halfway through. It does not schedule itself: this class is the membership authority, and
    /// a timer here would make every test that touches registration also a test about
    /// time. <c>BrokerSessionSweeper</c> drives it.
    /// </para>
    /// </remarks>
    public IReadOnlyList<int> ExpireStaleSessions(TimeSpan timeout)
    {
        // Only the controller hears from the brokers, so only it can say that one has gone silent (#320): any
        // other broker hears no heartbeat at all and would fence every broker it knows.
        if (_decides is { } decides && !decides())
            return [];

        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;

        List<int>? expired = null;

        foreach (var kvp in _registrations)
        {
            var registration = kvp.Value;
            if (registration.IsFenced) continue;
            // The controller sends itself no heartbeat: its own session does not run out while it is in office.
            if (_decides is not null && registration.BrokerId == _localBrokerId) continue;
            if (nowUtc - registration.LastContactUtc <= timeout) continue;

            // Re-check under the lock the registration paths use, so a heartbeat landing
            // between the read above and here is not overwritten by a stale verdict.
            lock (_epochLock)
            {
                if (registration.IsFenced || nowUtc - registration.LastContactUtc <= timeout)
                    continue;

                registration.IsFenced = true;
                registration.FencedSinceUtc = nowUtc;
                registration.UndecidedFences++;
            }

            (expired ??= []).Add(registration.BrokerId);
            LogSessionExpired(registration.BrokerId, (long)(nowUtc - registration.LastContactUtc).TotalMilliseconds);
            FenceChanged?.Invoke(registration.BrokerId, registration.BrokerEpoch, true);
        }

        return expired ?? (IReadOnlyList<int>)[];
    }

    /// <summary>Process a broker heartbeat, returning the fence/caught-up/shutdown state.</summary>
    /// <param name="input">The heartbeat.</param>
    public BrokerHeartbeatOutcome Heartbeat(BrokerHeartbeatInput input)
    {
        var now = _timeProvider.GetUtcNow().UtcDateTime;

        if (!_registrations.TryGetValue(input.BrokerId, out var registration))
        {
            LogUnregisteredHeartbeat(input.BrokerId);
            return new BrokerHeartbeatOutcome(ClusterRpcStatus.BrokerNotAvailable, IsFenced: true, IsCaughtUp: false, ShouldShutDown: false);
        }

        if (input.BrokerEpoch != registration.BrokerEpoch)
        {
            LogStaleBrokerEpoch(input.BrokerId, input.BrokerEpoch, registration.BrokerEpoch);
            return new BrokerHeartbeatOutcome(ClusterRpcStatus.StaleBrokerEpoch, IsFenced: true, IsCaughtUp: false, ShouldShutDown: false);
        }

        // The heartbeat's whole point, and what the record could not hold before: that we
        // heard from this broker just now. Written after the epoch check, so a stale-epoch
        // frame from a zombie does not keep a session alive.
        registration.LastContactUtc = now;
        registration.CurrentMetadataOffset = input.CurrentMetadataOffset;
        var offline = RegisteredLogDirs(input.BrokerId, input.OfflineLogDirs);
        var newlyOffline = RecordOfflineLogDirs(registration, offline);

        // Kafka's rule (#160). The broker epoch IS the committed index of this broker's own
        // registration entry (#171), which is exactly Kafka's registerBrokerRecordOffset — so
        // "caught up" means the broker has consumed the metadata log up to and including its own
        // registration:
        //
        //     if (request.currentMetadataOffset() >= registerBrokerRecordOffset) → UNFENCED
        //
        // Comparing against the controller's CURRENT position instead would be a race the broker
        // cannot win: the lifecycle loop is serial, so its report is up to interval + request
        // timeout old before the controller reads it.
        //
        // This used to have a permissive branch for push-mode metadata, which carried no position
        // and so admitted every broker that heartbeated. Both the push model and the composed epoch
        // it depended on are gone (#163, #171), and with them the case where "behind" was undefined.
        var isCaughtUp = registration.CurrentMetadataOffset >= registration.BrokerEpoch;
        var shouldShutDown = false;

        if (input.WantFence && !registration.IsFenced)
        {
            Record(registration, fenced: true, now);
            FenceChanged?.Invoke(input.BrokerId, registration.BrokerEpoch, true);
        }
        else if (!input.WantFence && registration.IsFenced && isCaughtUp)
        {
            // Minimum dwell in the fenced state (#161). A fenced broker is left out of
            // metadata pushes, so every crossing of the fence line costs a full push to
            // every peer. A broker on a marginal link would otherwise expire, be fenced,
            // heartbeat once, unfence, and repeat — one push per crossing, indefinitely.
            //
            // Time-based rather than "N consecutive good heartbeats": the flapping is
            // time-shaped, and at a 3 s interval a dwell already implies several
            // heartbeats. Two mechanisms for one goal would only need reconciling.
            //
            // It delays legitimate recovery by the same amount, which is the trade and
            // why the default is short relative to the session timeout.
            // No clock means the fence was never raised against this broker's conduct —
            // it is the initial one from registration, which the dwell does not govern.
            var dwell = registration.FencedSinceUtc is { } since ? now - since : TimeSpan.MaxValue;
            if (dwell < _minFencedDwell)
            {
                LogUnfenceDeferred(input.BrokerId, (long)dwell.TotalMilliseconds,
                    (long)_minFencedDwell.TotalMilliseconds);
            }
            else
            {
                LogUnfenced(input.BrokerId, input.CurrentMetadataOffset);
                Record(registration, fenced: false, null);
                FenceChanged?.Invoke(input.BrokerId, registration.BrokerEpoch, false);
            }
        }

        if (input.WantShutDown)
        {
            // Immediate approval (partition migration before shutdown is a later increment).
            shouldShutDown = true;
        }

        AnnounceOfflineLogDirs(input.BrokerId, offline, newlyOffline);

        return new BrokerHeartbeatOutcome(ClusterRpcStatus.None, registration.IsFenced, isCaughtUp, shouldShutDown);
    }

    /// <summary>
    /// Raised with each heartbeat that reports log directories of a broker offline (#162): the broker id and those
    /// directories. The controller moves the leaderships of the replicas in them.
    /// </summary>
    /// <remarks>
    /// With each one, not only the first (#312): a partition whose successor was out of sync when the directory failed
    /// can move once it is back, a move the change of the controller interrupted is taken up again, and a controller
    /// that is elected a second time had heard of the directory before. Where nothing is left to move, the controller
    /// does nothing.
    /// </remarks>
    public event Action<int, IReadOnlyList<Guid>>? LogDirsOffline;

    /// <summary>
    /// Reports the failed log directories of the broker this membership runs on, while it is the controller; without
    /// effect while another one is (#312).
    /// </summary>
    /// <remarks>
    /// A controller sends itself no heartbeat. One whose own disk failed, or that was elected after it had, kept its
    /// leaderships and its places in the ISRs, and answered every client with a storage error.
    /// </remarks>
    public void ReportOwnOfflineLogDirs(IReadOnlyList<Guid> offline)
    {
        if (_decides?.Invoke() != true || !_registrations.TryGetValue(_localBrokerId, out var registration))
            return;

        AnnounceOfflineLogDirs(_localBrokerId, offline, RecordOfflineLogDirs(registration, offline));
    }

    /// <summary>
    /// Of the directories a broker reports offline, those it is registered with (#244): Kafka's controller goes by
    /// the ones it knows, too. A report that names another one is of a directory the broker has replaced since, or
    /// of none of its own, and takes nothing off it.
    /// </summary>
    /// <remarks>
    /// Asked of a Surgewave broker, which has one log directory and registers it. A Kafka broker has several, of which
    /// the registration keeps the first, and a broker of an older version registered none: they are believed.
    /// </remarks>
    private IReadOnlyList<Guid> RegisteredLogDirs(int brokerId, IReadOnlyList<Guid> reported)
    {
        if (reported.Count == 0
            || _clusterState.GetBroker(brokerId) is not { } broker
            || broker.DirectoryId == Guid.Empty
            || broker.InterBrokerProtocol < InterBrokerProtocolFeature.Native
            || (reported.Count == 1 && reported[0] == broker.DirectoryId))
        {
            return reported;
        }

        LogUnregisteredLogDirs(brokerId, string.Join(",", reported.Where(dir => dir != broker.DirectoryId)), broker.DirectoryId);
        return reported.Contains(broker.DirectoryId) ? [broker.DirectoryId] : [];
    }

    private void AnnounceOfflineLogDirs(int brokerId, IReadOnlyList<Guid> offline, List<Guid>? newlyOffline)
    {
        if (newlyOffline is not null)
            LogLogDirsOffline(brokerId, string.Join(",", newlyOffline));

        if (offline.Count == 0)
            return;

        try
        {
            LogDirsOffline?.Invoke(brokerId, offline);
        }
        catch (Exception ex)
        {
            LogLogDirsOfflineHandlerFailed(ex, brokerId);
        }
    }

    /// <summary>Whether a heartbeat of the broker's current incarnation has reported any of its log directories offline.</summary>
    /// <remarks>
    /// Surgewave keeps all of a broker's replicas in its one log directory and assigns none of them to a directory of
    /// its own, so a broker with an offline log directory has every replica offline: none of them may be elected or
    /// return to an ISR while it is (#162).
    /// </remarks>
    public bool HasOfflineLogDirs(int brokerId)
        => _registrations.TryGetValue(brokerId, out var reg) && reg.OfflineLogDirs.Count > 0;

    // The directories of the report this registration has not recorded yet, or null when there are none.
    private List<Guid>? RecordOfflineLogDirs(BrokerRegistrationRecord registration, IReadOnlyList<Guid> reported)
    {
        if (reported.Count == 0)
            return null;

        List<Guid>? added = null;
        lock (_epochLock)
        {
            foreach (var dir in reported)
            {
                if (registration.OfflineLogDirs.Contains(dir) || (added?.Contains(dir) ?? false))
                    continue;
                (added ??= []).Add(dir);
            }

            if (added is not null)
                registration.OfflineLogDirs = registration.OfflineLogDirs.Union(added);
        }

        return added;
    }

    // Who decides about fences here, and for which broker it does not decide by a session: set where the membership
    // is part of a cluster, see SetAuthority.
    private Func<bool>? _decides;
    private int _localBrokerId = -1;

    /// <summary>
    /// Says when this broker decides who is fenced — while it is the controller — and which broker it is itself
    /// (#320). Without it every broker decides, as a membership service on its own does.
    /// </summary>
    public void SetAuthority(int localBrokerId, Func<bool> isController)
    {
        _localBrokerId = localBrokerId;
        _decides = isController;
    }

    /// <summary>
    /// Raised when this broker has decided to fence or unfence a broker: its id, the epoch of the registration the
    /// decision is about, and whether it is fenced now. The controller writes the decision to the metadata log, from
    /// which every broker applies it (<see cref="ApplyReplicatedFence"/>).
    /// </summary>
    public event Action<int, long, bool>? FenceChanged;

    /// <summary>Raised when a fence change from the metadata log has been applied here: the broker and its state.</summary>
    public event Action<int, bool>? FenceApplied;

    /// <summary>
    /// Applies a controller's decision about a broker's fence from the metadata log (#320).
    /// </summary>
    /// <remarks>
    /// The fence state was known to the controller alone, and only for the brokers that had sent it a heartbeat:
    /// every other broker held every registered broker to be fenced, the controller held itself to be, and a new
    /// controller started with everyone fenced. A decision about a registration that has been replaced since — the
    /// broker re-registered, with a new epoch, and starts fenced — is left alone.
    /// </remarks>
    public void ApplyReplicatedFence(int brokerId, long brokerEpoch, bool fenced)
    {
        lock (_epochLock)
        {
            if (!_registrations.TryGetValue(brokerId, out var registration) || registration.BrokerEpoch != brokerEpoch)
                return;

            var now = _timeProvider.GetUtcNow().UtcDateTime;

            // The controller's own record is ahead of the log (#336): a heartbeat changes it at once and the entry is
            // applied later. An entry with a newer decision of this controller behind it is not taken over the record,
            // which has that one already. A broker that is not the controller has nothing but the log.
            var superseded = false;
            if (_decides is { } decides && decides())
                superseded = registration.UndecidedFences > 0 && --registration.UndecidedFences > 0;
            else
                registration.UndecidedFences = 0;

            if (superseded)
                return;

            if (registration.IsFenced != fenced)
            {
                registration.IsFenced = fenced;
                registration.FencedSinceUtc = fenced ? now : null;
            }

            LogFenceApplied(brokerId, fenced ? "fenced" : "unfenced");

            // A broker this one learns to be unfenced has a session from now: the time it was last heard from is
            // the controller's to know, and a broker that becomes the controller later starts from here.
            if (!fenced)
                registration.LastContactUtc = now;
        }

        FenceApplied?.Invoke(brokerId, fenced);
    }

    /// <summary>
    /// A decision <see cref="FenceChanged"/> told of did not get into the metadata log (#336): no entry of it will be
    /// applied.
    /// </summary>
    public void FenceNotWritten(int brokerId, long brokerEpoch)
    {
        lock (_epochLock)
        {
            if (_registrations.TryGetValue(brokerId, out var registration) && registration.BrokerEpoch == brokerEpoch
                && registration.UndecidedFences > 0)
            {
                registration.UndecidedFences--;
            }
        }
    }

    private void Record(BrokerRegistrationRecord registration, bool fenced, DateTime? since)
    {
        lock (_epochLock)
        {
            registration.IsFenced = fenced;
            registration.FencedSinceUtc = since;
            registration.UndecidedFences++;
        }
    }

    /// <summary>
    /// Gives every unfenced broker a session from now: for a broker that has just become the controller (#320). What
    /// it knows of them is when it applied their fence state, which may be long ago; measured from there, its first
    /// sweep would fence every broker of the cluster.
    /// </summary>
    public void RestartSessions()
    {
        var now = _timeProvider.GetUtcNow().UtcDateTime;
        lock (_epochLock)
        {
            foreach (var registration in _registrations.Values)
            {
                registration.UndecidedFences = 0;
                if (!registration.IsFenced)
                    registration.LastContactUtc = now;
            }
        }
    }

    /// <summary>Whether a broker is currently fenced (unknown brokers read as fenced).</summary>
    public bool IsBrokerFenced(int brokerId)
        => !_registrations.TryGetValue(brokerId, out var reg) || reg.IsFenced;

    /// <summary>
    /// Whether this broker is registered natively AND fenced.
    /// </summary>
    /// <remarks>
    /// The weaker question than <see cref="IsBrokerFenced"/>, which answers "fenced" for
    /// a broker it has never heard of — correct for "may this broker act", wrong for
    /// "should this broker be left out of a metadata push". The native path registers
    /// followers only, and only on the controller, so an unregistered broker is the
    /// normal case for the controller itself, for a Kafka-wire peer and for anyone
    /// during startup. Filtering those out would empty the push.
    /// </remarks>
    public bool IsKnownFenced(int brokerId)
        => _registrations.TryGetValue(brokerId, out var reg) && reg.IsFenced;

    private static bool IsReplication(ListenerSpec l)
        => string.Equals(l.Name, ReplicationListenerName, StringComparison.OrdinalIgnoreCase);

    private static BrokerNode NewBrokerNode(
        int brokerId, string host, int port, string? rack, short interBrokerProtocol,
        int? advertisedReplicationPort, int? existingReplicationPort)
    {
        var replicationPort = advertisedReplicationPort ?? existingReplicationPort;
        return replicationPort is { } rp
            ? new BrokerNode { BrokerId = brokerId, Host = host, Port = port, Rack = rack, InterBrokerProtocol = interBrokerProtocol, ReplicationPort = rp }
            : new BrokerNode { BrokerId = brokerId, Host = host, Port = port, Rack = rack, InterBrokerProtocol = interBrokerProtocol };
    }

    private sealed class BrokerRegistrationRecord
    {
        public required int BrokerId { get; init; }
        public required Guid IncarnationId { get; init; }
        public required long BrokerEpoch { get; init; }
        public bool IsFenced { get; set; } = true;

        /// <summary>The controller's changes of <see cref="IsFenced"/> whose entry of the metadata log is not applied yet (#336).</summary>
        public int UndecidedFences { get; set; }

        public long CurrentMetadataOffset { get; set; } = -1;

        /// <summary>
        /// The log directories this incarnation has reported offline (#162). Replaced whole under the epoch lock, so a
        /// reader without it sees one set or the next.
        /// </summary>
        public System.Collections.Immutable.ImmutableHashSet<Guid> OfflineLogDirs { get; set; } = [];

        /// <summary>
        /// When the fence last went up, or <c>null</c> while unfenced. Read by the dwell
        /// rule in <see cref="Heartbeat"/> (#161).
        /// </summary>
        public DateTime? FencedSinceUtc { get; set; }

        /// <summary>
        /// When this broker was last heard from. Without it a received heartbeat was
        /// indistinguishable from its absence the moment the call returned, so a broker
        /// that went silent stayed registered, unfenced and with a valid epoch (#123).
        /// </summary>
        public DateTime LastContactUtc { get; set; }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Ignored cluster id {Ignored} in the metadata log: the cluster's id is {ClusterId}, the first one written")]
    private partial void LogSecondClusterIdIgnored(string ignored, string clusterId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Applied replicated broker registration: BrokerId={BrokerId} epoch={Epoch} at {Host}:{Port} (level={Level})")]
    private partial void LogReplicatedRegistration(int brokerId, long epoch, string host, int port, short level);

    [LoggerMessage(Level = LogLevel.Information, Message = "Applied replicated broker removal: BrokerId={BrokerId} wasRegistered={WasRegistered}")]
    private partial void LogReplicatedRemoval(int brokerId, bool wasRegistered);

    [LoggerMessage(Level = LogLevel.Debug,
        Message = "Not unfencing broker {BrokerId} yet: fenced for {DwellMs} ms of a {MinDwellMs} ms minimum")]
    private partial void LogUnfenceDeferred(int brokerId, long dwellMs, long minDwellMs);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Fencing broker {BrokerId}: no native heartbeat for {SilentForMs} ms")]
    private partial void LogSessionExpired(int brokerId, long silentForMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} is {State}, as the metadata log says")]
    private partial void LogFenceApplied(int brokerId, string state);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Heartbeat from unregistered broker {BrokerId}")]
    private partial void LogUnregisteredHeartbeat(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Heartbeat from broker {BrokerId} with stale epoch {RequestEpoch} (expected {ExpectedEpoch})")]
    private partial void LogStaleBrokerEpoch(int brokerId, long requestEpoch, long expectedEpoch);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Broker {BrokerId} reports log directories offline: {Directories}")]
    private partial void LogLogDirsOffline(int brokerId, string directories);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Broker {BrokerId} reports log directories offline it is not registered with: {Directories}; its own is {Registered}")]
    private partial void LogUnregisteredLogDirs(int brokerId, string directories, Guid registered);

    [LoggerMessage(Level = LogLevel.Error, Message = "Handling the offline log directories of broker {BrokerId} failed")]
    private partial void LogLogDirsOfflineHandlerFailed(Exception ex, int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Unfencing broker {BrokerId} (caught up at metadata offset {Offset})")]
    private partial void LogUnfenced(int brokerId, long offset);
}
