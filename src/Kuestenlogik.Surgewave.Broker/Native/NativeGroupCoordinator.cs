using Kuestenlogik.Surgewave.Broker.Coordination;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Microsoft.Extensions.Logging;
using DeleteGroupResult = Kuestenlogik.Surgewave.Broker.Native.Coordination.DeleteGroupResult;
using DescribeGroupResult = Kuestenlogik.Surgewave.Broker.Native.Coordination.DescribeGroupResult;
using JoinGroupMemberInfo = Kuestenlogik.Surgewave.Broker.Native.Coordination.JoinGroupMemberInfo;
using JoinGroupResult = Kuestenlogik.Surgewave.Broker.Native.Coordination.JoinGroupResult;
using LeaveGroupResult = Kuestenlogik.Surgewave.Broker.Native.Coordination.LeaveGroupResult;
using SyncGroupResult = Kuestenlogik.Surgewave.Broker.Native.Coordination.SyncGroupResult;

namespace Kuestenlogik.Surgewave.Broker.Native;

/// <summary>
/// Consumer group coordinator for Surgewave Native protocol.
/// Manages consumer group lifecycle, membership, and partition assignments.
/// </summary>
public sealed class NativeGroupCoordinator
{
    private readonly ILogger<NativeGroupCoordinator> _logger;
    // The offsets every group commits, in __consumer_offsets (#205); in memory without a store.
    private readonly OffsetStore _offsetStore;
    private readonly SubscriptionManager _subscriptionManager = new();

    // Membership and rebalancing are the same as for groups of the Kafka protocol, in groups of their own: a join
    // round that waits for every member, a sync that waits for the leader's assignment, a session that runs out (#42).
    private readonly ConsumerGroupCoordinator _groups;

    // Groups known only by a commit: nobody has joined them.
    private readonly HashSet<string> _memberless = new(StringComparer.Ordinal);
    private readonly Lock _lock = new();

    /// <summary>Creates the native group coordinator.</summary>
    public NativeGroupCoordinator(
        ILogger<NativeGroupCoordinator> logger, OffsetStore? offsetStore = null, TimeProvider? timeProvider = null)
    {
        _logger = logger;
        _offsetStore = offsetStore ?? OffsetStore.InMemory();
        _groups = new ConsumerGroupCoordinator(logger, timeProvider: timeProvider);
    }

    /// <summary>
    /// Gets the subscription manager for advanced subscription type dispatch.
    /// </summary>
    public SubscriptionManager SubscriptionManager => _subscriptionManager;

    /// <summary>
    /// Joins the group and waits until every member has: the answer names the generation, and to the leader the
    /// members. A member that does not come back holds the round up until its session or the rebalance timeout runs out.
    /// </summary>
    public async Task<JoinGroupResult> JoinGroupAsync(
        string groupId,
        string? memberId,
        string? groupInstanceId,
        string clientId,
        string protocolType,
        int sessionTimeoutMs,
        int rebalanceTimeoutMs,
        List<GroupProtocol> protocols,
        CancellationToken cancellationToken = default)
    {
        var joined = await _groups.JoinGroupAsync(new Kuestenlogik.Surgewave.Coordination.Consumer.JoinGroupCommand
        {
            GroupId = groupId,
            MemberId = memberId ?? "",
            TakesUnknownMemberId = true,
            ClientId = clientId,
            GroupInstanceId = groupInstanceId,
            ProtocolType = protocolType,
            SessionTimeoutMs = sessionTimeoutMs,
            RebalanceTimeoutMs = rebalanceTimeoutMs,
            Protocols = [.. protocols.Select(p => new GroupJoinProtocol(p.Name, p.Metadata))],
        }, cancellationToken).ConfigureAwait(false);

        return new JoinGroupResult
        {
            ErrorCode = ToNativeErrorCode(joined.Status),
            GenerationId = joined.GenerationId,
            ProtocolName = joined.ProtocolName,
            LeaderId = joined.LeaderId,
            MemberId = joined.MemberId,
            Members = [.. joined.Members.Select(m => new JoinGroupMemberInfo
            {
                MemberId = m.MemberId,
                GroupInstanceId = m.GroupInstanceId,
                Metadata = m.Metadata
            })],
        };
    }

    /// <summary>
    /// Join a consumer group with a specific subscription type.
    /// The subscription type determines how messages are dispatched and how many consumers can join.
    /// </summary>
    public async Task<JoinGroupResult> JoinGroupAsync(
        string groupId,
        string? memberId,
        string? groupInstanceId,
        string clientId,
        string protocolType,
        int sessionTimeoutMs,
        int rebalanceTimeoutMs,
        List<GroupProtocol> protocols,
        SubscriptionType subscriptionType,
        CancellationToken cancellationToken = default)
    {
        if (subscriptionType != SubscriptionType.Standard)
        {
            // The subscription is admitted or refused by member, so the id is given out before the group is joined.
            if (string.IsNullOrEmpty(memberId))
                memberId = $"{clientId}-{Guid.NewGuid()}";

            var admitted = _subscriptionManager.Subscribe(groupId, subscriptionType, memberId);
            if (admitted.ErrorCode != 0)
            {
                _logger.LogDebug("Subscription rejected for {MemberId} on group {GroupId}: {Error}",
                    memberId, groupId, admitted.ErrorMessage);
                return new JoinGroupResult { ErrorCode = (ushort)admitted.ErrorCode, MemberId = memberId, Members = [] };
            }
        }

        return await JoinGroupAsync(groupId, memberId, groupInstanceId, clientId, protocolType,
            sessionTimeoutMs, rebalanceTimeoutMs, protocols, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Handle consumer disconnection for failover subscriptions.
    /// </summary>
    public void HandleConsumerDisconnect(string memberId)
    {
        _subscriptionManager.HandleConsumerFailure(memberId);
        _logger.LogDebug("Handled consumer disconnect for subscription failover: {MemberId}", memberId);
    }

    /// <summary>Hands in the leader's assignment, or waits for it, and answers with the member's own part.</summary>
    public async Task<SyncGroupResult> SyncGroupAsync(
        string groupId,
        string memberId,
        int generationId,
        List<MemberAssignment> assignments,
        CancellationToken cancellationToken = default)
    {
        if (!Exists(groupId))
            return new SyncGroupResult { ErrorCode = GroupNotFound };

        var synced = await _groups.SyncGroupAsync(new Kuestenlogik.Surgewave.Coordination.Consumer.SyncGroupCommand
        {
            GroupId = groupId,
            MemberId = memberId,
            GenerationId = generationId,
            Assignments = [.. assignments.Select(a => new SyncGroupAssignmentInput(a.MemberId, a.Assignment))],
        }, cancellationToken).ConfigureAwait(false);
        return new SyncGroupResult { ErrorCode = ToNativeErrorCode(synced.Status), Assignment = synced.Assignment };
    }

    /// <summary>Notes that a member is alive.</summary>
    public HeartbeatResult Heartbeat(string groupId, string memberId, int generationId)
        => new()
        {
            ErrorCode = Exists(groupId)
                ? ToNativeErrorCode(_groups.Heartbeat(new GroupHeartbeatCommand(groupId, memberId, generationId)).Status)
                : GroupNotFound
        };

    /// <summary>Takes a member out of its group.</summary>
    public LeaveGroupResult LeaveGroup(string groupId, string memberId)
    {
        if (!Exists(groupId))
            return new LeaveGroupResult { ErrorCode = GroupNotFound };

        // Leaving a group one is no longer a member of is what was asked for.
        _groups.LeaveGroup(new LeaveGroupCommand { GroupId = groupId, MemberId = memberId, Members = [] });
        return new LeaveGroupResult { ErrorCode = 0 };
    }

    /// <summary>The groups.</summary>
    public List<GroupInfo> ListGroups()
    {
        var groups = _groups.ListGroups(statesFilter: null)
            .Select(g => new GroupInfo { GroupId = g.GroupId, ProtocolType = g.ProtocolType, State = g.GroupState })
            .ToList();
        lock (_lock)
        {
            groups.AddRange(_memberless
                .Where(id => !groups.Exists(g => g.GroupId == id))
                .Select(id => new GroupInfo { GroupId = id, ProtocolType = "consumer", State = "Empty" }));
        }
        return groups;
    }

    /// <summary>A group with its members.</summary>
    public DescribeGroupResult DescribeGroup(string groupId)
    {
        if (_groups.GenerationOf(groupId) is not { } generation)
        {
            return Exists(groupId)
                ? new DescribeGroupResult { GroupId = groupId, State = "Empty", ProtocolType = "consumer" }
                : new DescribeGroupResult { ErrorCode = GroupNotFound };
        }

        var group = _groups.DescribeGroups([groupId])[0];
        return new DescribeGroupResult
        {
            ErrorCode = 0,
            GroupId = groupId,
            State = group.GroupState,
            ProtocolType = group.ProtocolType,
            ProtocolName = group.ProtocolData,
            GenerationId = generation,
            Members = [.. group.Members.Select(m => new GroupMemberInfo
            {
                MemberId = m.MemberId,
                GroupInstanceId = m.GroupInstanceId,
                ClientId = m.ClientId,
                Metadata = m.MemberMetadata,
                Assignment = m.MemberAssignment
            })]
        };
    }

    /// <summary>Deletes a group without members.</summary>
    public DeleteGroupResult DeleteGroup(string groupId)
    {
        if (!Exists(groupId))
            return new DeleteGroupResult { ErrorCode = GroupNotFound };
        if (!_groups.TryRemoveEmpty(groupId))
            return new DeleteGroupResult { ErrorCode = 18 }; // GroupNotEmpty

        lock (_lock)
            _memberless.Remove(groupId);
        _logger.LogInformation("Deleted consumer group: {GroupId}", groupId);
        return new DeleteGroupResult { ErrorCode = 0 };
    }

    private const ushort GroupNotFound = 10;

    private bool Exists(string groupId)
    {
        if (_groups.GenerationOf(groupId) is not null)
            return true;
        lock (_lock)
            return _memberless.Contains(groupId);
    }

    private static ushort ToNativeErrorCode(ConsumerGroupErrorStatus status) => status switch
    {
        ConsumerGroupErrorStatus.None => 0,
        ConsumerGroupErrorStatus.RebalanceInProgress => 11,
        ConsumerGroupErrorStatus.UnknownMember => 15,
        ConsumerGroupErrorStatus.IllegalGeneration => 16,
        ConsumerGroupErrorStatus.NotCoordinator => 20,
        _ => 21, // CoordinatorNotAvailable
    };

    private Kuestenlogik.Surgewave.Coordination.Coordinators.ICoordinatorLocator? _coordinators;

    /// <summary>
    /// Sets who coordinates which group (#204) — the same answer the Kafka FindCoordinator gives, so a native and a
    /// Kafka client of one group meet at one coordinator.
    /// </summary>
    public void SetCoordinatorLocator(Kuestenlogik.Surgewave.Coordination.Coordinators.ICoordinatorLocator coordinators)
        => _coordinators = coordinators;

    /// <summary>The broker that coordinates a group or transactional id.</summary>
    public FindCoordinatorResult FindCoordinator(string key, byte keyType)
    {
        // It answered broker 0 at localhost:9092 whatever the broker's id, host and port were. Without a locator
        // there is no answer to give: COORDINATOR_NOT_AVAILABLE, and the client asks again.
        var location = _coordinators?.Locate(
            keyType == 1
                ? Kuestenlogik.Surgewave.Coordination.Coordinators.CoordinatorKind.Transaction
                : Kuestenlogik.Surgewave.Coordination.Coordinators.CoordinatorKind.Group,
            key);
        if (location is not { Status: Kuestenlogik.Surgewave.Coordination.Coordinators.CoordinatorLookupStatus.Ok } found)
            return new FindCoordinatorResult { ErrorCode = (ushort)Kuestenlogik.Surgewave.Protocol.Native.SurgewaveErrorCode.CoordinatorNotAvailable, CoordinatorId = -1 };

        return new FindCoordinatorResult
        {
            ErrorCode = 0,
            CoordinatorId = found.BrokerId,
            Host = found.Host,
            Port = found.Port,
        };
    }

    /// <summary>Commits the offset; answered once <c>__consumer_offsets</c> has it durably (#205).</summary>
    public async Task<CommitOffsetResult> CommitOffsetAsync(
        string groupId,
        string memberId,
        int generationId,
        string topic,
        int partition,
        long offset,
        string? metadata,
        CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            // A commit for a group nobody joined creates it, as Kafka does for a group without members.
            _memberless.Add(groupId);
        }

        var written = await _offsetStore.CommitOffsetAsync(groupId, topic, partition, offset, cancellationToken).ConfigureAwait(false);
        return new CommitOffsetResult { ErrorCode = ToNativeErrorCode(written) };
    }

    // The native protocol has no load-in-progress code; a coordinator still loading is not available yet, and retried.
    private static ushort ToNativeErrorCode(StateWriteStatus status) => status switch
    {
        StateWriteStatus.Ok => 0,
        StateWriteStatus.NotCoordinator => 20, // NotCoordinator
        _ => 21, // CoordinatorNotAvailable
    };

    /// <param name="groupId">The id of the group.</param>
    /// <param name="topic">The name of the topic.</param>
    /// <param name="partition">The partition.</param>
    /// <param name="requireStable">
    /// Refuse while a transaction holds an offset for the partition that is neither committed nor aborted yet, rather
    /// than answer the one before it.
    /// </param>
    public FetchOffsetResult FetchOffset(string groupId, string topic, int partition, bool requireStable = false)
    {
        if (requireStable && _offsetStore.OwnershipOf(groupId) == CoordinatorOwnership.Owned
            && _offsetStore.HasPendingOffset(groupId, topic, partition))
        {
            return new FetchOffsetResult { ErrorCode = 34, Offset = -1 }; // ConcurrentTransactions
        }

        return _offsetStore.OwnershipOf(groupId) switch
        {
            CoordinatorOwnership.Owned => new FetchOffsetResult { ErrorCode = 0, Offset = _offsetStore.GetCommittedOffset(groupId, topic, partition) },
            CoordinatorOwnership.Loading => new FetchOffsetResult { ErrorCode = 21, Offset = -1 }, // CoordinatorNotAvailable
            _ => new FetchOffsetResult { ErrorCode = 20, Offset = -1 }, // NotCoordinator
        };
    }
}
