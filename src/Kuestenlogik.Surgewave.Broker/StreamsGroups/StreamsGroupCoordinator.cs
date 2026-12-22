using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Broker.Coordination;
using Kuestenlogik.Surgewave.Broker.GroupOffsets;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Streams;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>
/// Coordinates streams groups (KIP-1071): the members of a Kafka Streams application bring its topology, the coordinator
/// creates the internal topics it needs, gives the tasks out and moves them from member to member without two running
/// the same one.
/// </summary>
/// <remarks>
/// Served by the broker that leads the group's partition of <c>__consumer_offsets</c>, where the group's records are; a
/// heartbeat is answered once they are durable, so a broker that takes the partition over goes on where this one was.
/// Behaves as Kafka's coordinator does, but for these: warm-up tasks are never given, the first member of a group is not
/// kept waiting for others, and the topology's description is kept here in memory instead of by a plugin.
/// </remarks>
public sealed partial class StreamsGroupCoordinator : IStreamsGroupCoordinator
{
    internal const int JoinEpoch = 0;
    internal const int LeaveEpoch = -1;
    internal const int LeaveStaticEpoch = -2;

    private const int AcceptableRecoveryLag = 10_000;
    private const int TaskOffsetIntervalMs = 60_000;

    private readonly ILogger<StreamsGroupCoordinator> _logger;
    private readonly LogManager _logManager;
    private readonly OffsetStore _offsets;
    private readonly GroupStateLog<StreamsGroupState> _state;
    private readonly StreamsGroupSettings _settings;
    private readonly TimeProvider _time;

    // Why an internal topic could not be created, for the members to be told.
    private readonly ConcurrentDictionary<string, string> _notCreated = new(StringComparer.Ordinal);

    /// <param name="logger">The logger.</param>
    /// <param name="logManager">The topics, and where to create them.</param>
    /// <param name="offsets">
    /// The store of <c>__consumer_offsets</c> the group's records are kept in; without one, a store in memory that owns
    /// every group.
    /// </param>
    /// <param name="settings">What groups run with; Kafka's defaults without.</param>
    /// <param name="time">The clock of the members' sessions.</param>
    public StreamsGroupCoordinator(
        ILogger<StreamsGroupCoordinator> logger,
        LogManager logManager,
        OffsetStore? offsets = null,
        StreamsGroupSettings? settings = null,
        TimeProvider? time = null)
    {
        _logger = logger;
        _logManager = logManager;
        _offsets = offsets ?? OffsetStore.InMemory();
        _settings = settings ?? new StreamsGroupSettings();
        _time = time ?? TimeProvider.System;
        _state = new GroupStateLog<StreamsGroupState>(
            _offsets, k => StreamsGroupRecords.IsStreamsGroupKey(k), ReadGroup, StreamsGroupRecords.Of);
    }

    // A group taken over: its members have not been heard here, so each has a whole session from now.
    private StreamsGroupState? ReadGroup(string groupId, IReadOnlyList<(byte[] Key, byte[] Value)> records)
    {
        var group = StreamsGroupRecords.Read(groupId, records);
        foreach (var member in group?.Members.Values ?? Enumerable.Empty<StreamsGroupMember>())
        {
            member.LastHeartbeat = _time.GetUtcNow();
            SetRevocationDeadline(member);
        }
        return group;
    }

    /// <inheritdoc />
    public async Task<StreamsHeartbeatResult> HeartbeatAsync(StreamsHeartbeatCommand command, CancellationToken cancellationToken)
    {
        if (WhatIsWrongWith(command) is { } wrong)
            return Refused(command, StreamsGroupErrorStatus.InvalidRequest, wrong);

        switch (_offsets.OwnershipOf(command.GroupId))
        {
            case CoordinatorOwnership.NotOwned:
                return Refused(command, StreamsGroupErrorStatus.NotCoordinator, $"This broker does not coordinate group {command.GroupId}.");
            case CoordinatorOwnership.Loading:
                return Refused(command, StreamsGroupErrorStatus.CoordinatorLoadInProgress, $"This broker is taking group {command.GroupId} over.");
        }

        if (command.Topology is { } topology)
            command = command with { Topology = StreamsGroupRecords.Ordered(topology) };
        try
        {
            if (command.MemberEpoch >= JoinEpoch)
                await CreateInternalTopicsAsync(command, cancellationToken).ConfigureAwait(false);

            return await _state.ChangeAsync(
                command.GroupId,
                () => Heartbeat(command),
                written => Refused(command, StatusOf(written), null),
                cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidStreamsTopologyException ex)
        {
            return Refused(command, StreamsGroupErrorStatus.InvalidTopology, ex.Message);
        }
    }

    // What Kafka refuses before it looks at the group.
    private static string? WhatIsWrongWith(StreamsHeartbeatCommand command)
    {
        if (string.IsNullOrEmpty(command.MemberId)) return "MemberId can't be empty.";
        if (string.IsNullOrEmpty(command.GroupId)) return "GroupId can't be empty.";
        if (command.InstanceId is { Length: 0 }) return "InstanceId can't be empty.";
        if (command.RackId is { Length: 0 }) return "RackId can't be empty.";

        if (command.MemberEpoch == JoinEpoch)
        {
            if (command.RebalanceTimeoutMs == -1) return "RebalanceTimeoutMs must be provided in first request.";
            if (command.ActiveTasks is { Count: > 0 }) return "ActiveTasks must be empty when (re-)joining.";
            if (command.StandbyTasks is { Count: > 0 }) return "StandbyTasks must be empty when (re-)joining.";
            if (command.WarmupTasks is { Count: > 0 }) return "WarmupTasks must be empty when (re-)joining.";
            if (command.Topology is null) return "Topology must be non-null when (re-)joining.";
        }
        else if (command.MemberEpoch == LeaveStaticEpoch)
        {
            if (command.InstanceId is null) return "InstanceId can't be null.";
        }
        else if (command.MemberEpoch < LeaveStaticEpoch)
        {
            return $"MemberEpoch is {command.MemberEpoch}, but must be greater than or equal to -2.";
        }

        var kinds = (command.ActiveTasks is null ? 0 : 1) + (command.StandbyTasks is null ? 0 : 1) + (command.WarmupTasks is null ? 0 : 1);
        if (kinds is 1 or 2) return "If one task-type is non-null, all must be non-null.";
        if (command.MemberEpoch != JoinEpoch && command.Topology is not null) return "Topology can only be provided when (re-)joining.";
        return command.Topology is { } topology ? WhatIsWrongWith(topology) : null;
    }

    private static string? WhatIsWrongWith(StreamsTopology topology)
    {
        foreach (var subtopology in topology.Subtopologies)
        {
            if (subtopology.SourceTopicRegex.Count > 0)
                return "Regular expressions for source topics are not supported yet.";
            foreach (var changelog in subtopology.StateChangelogTopics)
            {
                if (changelog.Partitions != 0)
                    return $"Changelog topic {changelog.Name} must have an undefined partition count, but it is set to {changelog.Partitions}.";
            }
            if (subtopology.CopartitionGroups.Any(g => g.SourceTopics.Any(i => i < 0 || i >= subtopology.SourceTopics.Count)
                || g.RepartitionSourceTopics.Any(i => i < 0 || i >= subtopology.RepartitionSourceTopics.Count)))
                return $"A copartition group of subtopology {subtopology.SubtopologyId} names a topic the subtopology does not have.";
        }
        return topology.Subtopologies.GroupBy(s => s.SubtopologyId, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1) is { } twice
            ? $"The topology has more than one subtopology {twice.Key}."
            : null;
    }

    private int? PartitionsOf(string topic) => _logManager.KnownTopic(topic)?.PartitionCount;

    // Before the heartbeat rather than after it, as Kafka does: the member gets its tasks with this answer and not with
    // the next one, a heartbeat interval later.
    private async Task CreateInternalTopicsAsync(StreamsHeartbeatCommand command, CancellationToken cancellationToken)
    {
        StreamsTopology? topology;
        lock (_state.SyncRoot)
        {
            var group = _state.Current(command.GroupId);
            topology = group?.Topology ?? command.Topology;
        }
        if (topology is null)
            return;

        foreach (var topic in StreamsTopologyConfiguration.Of(topology, PartitionsOf).MissingInternalTopics)
        {
            try
            {
                await _logManager.CreateTopicAsync(
                    topic.Name, topic.Partitions,
                    topic.ReplicationFactor > 0 ? topic.ReplicationFactor : _settings.DefaultReplicationFactor,
                    topic.Configs.ToDictionary(StringComparer.Ordinal), cancellationToken).ConfigureAwait(false);
                _notCreated.TryRemove(topic.Name, out _);
                LogInternalTopicCreated(command.GroupId, topic.Name, topic.Partitions);
            }
            catch (TopicExistsException)
            {
                // Another member's heartbeat was first.
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                // The member is told, and its next heartbeat tries again.
                _notCreated[topic.Name] = ex.Message;
                LogInternalTopicNotCreated(command.GroupId, topic.Name, ex);
            }
        }
    }

    // Under SyncRoot, as everything below that has a group.
    private StreamsHeartbeatResult Heartbeat(StreamsHeartbeatCommand command)
    {
        var group = _state.Current(command.GroupId);
        if (command.MemberEpoch < JoinEpoch)
            return Leave(command, group);

        var joins = command.MemberEpoch == JoinEpoch;
        if (group is null && !joins)
            return Refused(command, StreamsGroupErrorStatus.GroupNotFound, $"Group {command.GroupId} not found.");

        // Everything that can refuse the request comes before the group is touched.
        if (WhyRefused(command, group) is { } refused)
            return refused;
        var configuration = StreamsTopologyConfiguration.Of(group?.Topology ?? command.Topology!, PartitionsOf);
        if (WhichTaskIsNot(command, configuration) is { } noTask)
            return Refused(command, StreamsGroupErrorStatus.InvalidRequest, noTask);

        if (group is null)
        {
            group = new StreamsGroupState { GroupId = command.GroupId };
            _state.Add(command.GroupId, group);
            LogGroupCreated(command.GroupId);
        }
        RemoveSilentMembers(group);

        var member = MemberFor(group, command, out var changed);
        var before = Assigned(member);
        var endpointBefore = member.UserEndpoint;
        changed |= Update(member, command, joins);

        if (group.Topology is null)
        {
            group.Topology = command.Topology;
            changed = true;
        }

        var validated = configuration.IsReady ? group.Topology!.Epoch : -1;
        if (changed || group.TopicsFingerprint != configuration.Fingerprint || group.ValidatedTopologyEpoch != validated)
        {
            if (group.ValidatedTopologyEpoch != validated)
                group.EndpointInformationEpoch++;
            group.TopicsFingerprint = configuration.Fingerprint;
            group.ValidatedTopologyEpoch = validated;
            NewAssignment(group, configuration);
        }

        StreamsMemberReconciler.Step(group, member, OwnedOf(command));
        SetRevocationDeadline(member);

        var assignmentChanged = before != Assigned(member);
        if (member.UserEndpoint != endpointBefore || (assignmentChanged && member.UserEndpoint is not null))
            group.EndpointInformationEpoch++;
        if (command.ShutdownApplication)
            group.ShutdownRequestedBy = member.MemberId;

        var tellsTasks = joins || assignmentChanged || command.ActiveTasks is not null;
        return new StreamsHeartbeatResult
        {
            MemberId = member.MemberId,
            MemberEpoch = member.MemberEpoch,
            HeartbeatIntervalMs = _settings.HeartbeatIntervalMs,
            AcceptableRecoveryLag = AcceptableRecoveryLag,
            TaskOffsetIntervalMs = TaskOffsetIntervalMs,
            Statuses = [.. StatusesFor(group, member, command, configuration)],
            ActiveTasks = tellsTasks ? ToAssignments(member.Active.Keys) : null,
            StandbyTasks = tellsTasks ? ToAssignments(member.Standby) : null,
            WarmupTasks = tellsTasks ? [] : null,
            EndpointInformationEpoch = group.EndpointInformationEpoch,
            PartitionsByUserEndpoint = command.EndpointInformationEpoch == group.EndpointInformationEpoch ? null : Endpoints(group, configuration),
            TopologyDescriptionRequired = command.KnowsVersion1 && member.TopologyEpoch == group.Topology!.Epoch
                && group.Description?.TopologyEpoch != group.Topology.Epoch,
        };
    }

    private static StreamsHeartbeatResult? WhyRefused(StreamsHeartbeatCommand command, StreamsGroupState? group)
    {
        if (group is null)
            return null;

        var member = group.Members.GetValueOrDefault(command.MemberId);
        if (command.MemberEpoch == JoinEpoch)
        {
            if (group.Topology is { } topology && command.Topology is { } brought && brought.Epoch >= topology.Epoch
                && !StreamsGroupRecords.AreSame(topology, brought))
            {
                return brought.Epoch == topology.Epoch
                    ? Refused(command, StreamsGroupErrorStatus.InvalidTopologyEpoch,
                        $"The topology sent by the member differs from the group's topology with the same epoch {topology.Epoch}. Make sure all members of the group run the same topology.")
                    : Refused(command, StreamsGroupErrorStatus.InvalidRequest, "Topology updates are not supported yet.");
            }
            if (member is not null && !string.Equals(member.InstanceId, command.InstanceId, StringComparison.Ordinal))
                return Refused(command, StreamsGroupErrorStatus.InvalidRequest, $"Member {command.MemberId} has the instance id {member.InstanceId}.");
            return command.InstanceId is { } id && group.StaticMember(id) is { } holder && holder != member && !holder.IsAway
                ? Refused(command, StreamsGroupErrorStatus.UnreleasedInstanceId,
                    $"Static member {command.MemberId} with instance id {id} cannot join the group because the instance id is owned by member {holder.MemberId}.")
                : null;
        }

        if (command.InstanceId is { } instanceId)
        {
            member = group.StaticMember(instanceId);
            if (member is not null && !string.Equals(member.MemberId, command.MemberId, StringComparison.Ordinal))
                return Refused(command, StreamsGroupErrorStatus.FencedInstanceId, $"Static member {command.MemberId} with instance id {instanceId} was fenced by member {member.MemberId}.");
        }
        if (member is null)
            return Refused(command, StreamsGroupErrorStatus.UnknownMember, $"Member {command.MemberId} is not a member of group {command.GroupId}.");

        // The epoch before is taken where the member has nothing it was not told it has: the answer with the new epoch
        // was lost.
        if (command.MemberEpoch == member.MemberEpoch
            || (command.MemberEpoch == member.PreviousMemberEpoch && OwnedOf(command) is { } owned
                && owned.Active.All(member.Active.ContainsKey) && owned.Standby.IsSubsetOf(member.Standby)))
            return null;
        return Refused(command, StreamsGroupErrorStatus.FencedEpoch,
            $"The streams group member has a {(command.MemberEpoch > member.MemberEpoch ? "greater" : "smaller")} member epoch ({command.MemberEpoch}) than the one known by the group coordinator ({member.MemberEpoch}). The member must abandon all its partitions and rejoin.");
    }

    private static string? WhichTaskIsNot(StreamsHeartbeatCommand command, StreamsTopologyConfiguration configuration)
    {
        if (!configuration.IsReady)
            return null;
        foreach (var task in (command.ActiveTasks ?? []).Concat(command.StandbyTasks ?? []).Concat(command.WarmupTasks ?? []))
        {
            if (!configuration.TaskCounts.TryGetValue(task.SubtopologyId, out var count))
                return $"Subtopology {task.SubtopologyId} does not exist in the topology.";
            foreach (var partition in task.Partitions)
            {
                if (partition < 0 || partition >= count)
                    return $"Task {partition} for subtopology {task.SubtopologyId} is invalid. Number of tasks for this subtopology: {count}";
            }
        }
        return null;
    }

    private StreamsGroupMember MemberFor(StreamsGroupState group, StreamsHeartbeatCommand command, out bool isNew)
    {
        isNew = false;
        var member = group.Members.GetValueOrDefault(command.MemberId);
        if (member is not null)
        {
            // Back under the id it left with.
            if (member.IsAway)
                (member.MemberEpoch, member.PreviousMemberEpoch) = (0, 0);
            return member;
        }

        member = new StreamsGroupMember { MemberId = command.MemberId, InstanceId = command.InstanceId };
        if (command.InstanceId is { } instanceId && group.StaticMember(instanceId) is { } left)
        {
            // A static member that is back gets what it had.
            member.Active = left.Active;
            member.Standby = left.Standby;
            member.TargetActive = left.TargetActive;
            member.TargetStandby = left.TargetStandby;
            member.RackId = left.RackId;
            member.ProcessId = left.ProcessId;
            member.ClientTags = left.ClientTags;
            member.UserEndpoint = left.UserEndpoint;
            member.TopologyEpoch = left.TopologyEpoch;
            group.Members.Remove(left.MemberId);
        }
        else
        {
            isNew = true;
        }
        group.Members[member.MemberId] = member;
        LogMemberJoined(group.GroupId, member.MemberId);
        return member;
    }

    // Whether the tasks are to be given out anew.
    private bool Update(StreamsGroupMember member, StreamsHeartbeatCommand command, bool joins)
    {
        var before = (member.ProcessId, member.RackId, member.TopologyEpoch, Tags(member.ClientTags));

        member.LastHeartbeat = _time.GetUtcNow();
        member.ClientId = command.ClientId ?? string.Empty;
        member.ClientHost = command.ClientHost ?? string.Empty;
        if (command.RebalanceTimeoutMs != -1)
            member.RebalanceTimeoutMs = command.RebalanceTimeoutMs;
        member.TopologyEpoch = command.Topology?.Epoch ?? member.TopologyEpoch;
        member.ProcessId = command.ProcessId ?? member.ProcessId;
        member.RackId = joins ? command.RackId : command.RackId ?? member.RackId;
        member.UserEndpoint = joins ? command.UserEndpoint : command.UserEndpoint ?? member.UserEndpoint;
        if (command.ClientTags is { } tags)
        {
            member.ClientTags = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (key, value) in tags)
                member.ClientTags[key] = value;
        }
        member.TaskOffsets = command.TaskOffsets ?? member.TaskOffsets;
        member.TaskEndOffsets = command.TaskEndOffsets ?? member.TaskEndOffsets;

        return before != (member.ProcessId, member.RackId, member.TopologyEpoch, Tags(member.ClientTags));

        static string Tags(Dictionary<string, string> tags)
            => string.Join('\n', tags.OrderBy(t => t.Key, StringComparer.Ordinal).Select(t => $"{t.Key}={t.Value}"));
    }

    private void NewAssignment(StreamsGroupState group, StreamsTopologyConfiguration configuration)
    {
        group.GroupEpoch++;
        group.AssignmentEpoch = group.GroupEpoch;
        var tasks = configuration.Tasks.ToList();

        // A member with another topology cannot run the group's tasks.
        var able = group.Members.Values.Where(m => m.TopologyEpoch == group.Topology?.Epoch).ToList();
        foreach (var member in group.Members.Values.Except(able))
            (member.TargetActive, member.TargetStandby) = ([], []);
        var withState = configuration.Topology.Subtopologies.Where(s => s.StateChangelogTopics.Count > 0).Select(s => s.SubtopologyId)
            .ToHashSet(StringComparer.Ordinal);
        StreamsTaskAssignor.Assign(able, tasks, withState.Contains, _settings.StandbyReplicas, _settings.RackAwareAssignmentTags);
        LogAssigned(group.GroupId, group.GroupEpoch, tasks.Count, able.Count);
    }

    private void NewAssignment(StreamsGroupState group)
    {
        if (group.Topology is { } topology)
            NewAssignment(group, StreamsTopologyConfiguration.Of(topology, PartitionsOf));
        else
            group.AssignmentEpoch = ++group.GroupEpoch;
    }

    private IEnumerable<StreamsGroupStatusInfo> StatusesFor(
        StreamsGroupState group, StreamsGroupMember member, StreamsHeartbeatCommand command, StreamsTopologyConfiguration configuration)
    {
        if (member.TopologyEpoch < group.Topology!.Epoch)
            yield return new(StreamsGroupStatusCode.StaleTopology,
                $"The member's topology epoch {member.TopologyEpoch} is behind the group's topology epoch {group.Topology.Epoch}.");
        if (configuration.Problem is { } problem)
        {
            var why = configuration.MissingInternalTopics.Where(t => _notCreated.ContainsKey(t.Name))
                .Select(t => $" {t.Name}: {_notCreated.GetValueOrDefault(t.Name)}");
            yield return problem with { Detail = problem.Detail + string.Concat(why) };
        }
        if (group.ShutdownRequestedBy is { } requestedBy)
            yield return new(StreamsGroupStatusCode.ShutdownApplication,
                $"Streams group member {requestedBy} encountered a fatal error and requested a shutdown for the entire application.");

        var missingTags = _settings.RackAwareAssignmentTags.Where(tag => !member.ClientTags.ContainsKey(tag)).ToList();
        if (command.KnowsVersion1 && missingTags.Count > 0)
            yield return new(StreamsGroupStatusCode.MissingClientTags,
                $"Missing required client tags for rack-aware standby assignment: [{string.Join(", ", missingTags)}]. Configure them via 'client.tag.<tagKey>' in your Streams config.");
    }

    private StreamsHeartbeatResult Leave(StreamsHeartbeatCommand command, StreamsGroupState? group)
    {
        if (group is null)
            return Refused(command, StreamsGroupErrorStatus.GroupNotFound, $"Group {command.GroupId} not found.");
        var member = command.InstanceId is { } id ? group.StaticMember(id) : group.Members.GetValueOrDefault(command.MemberId);
        if (member is null)
            return Refused(command, StreamsGroupErrorStatus.UnknownMember, $"Member {command.MemberId} is not a member of group {command.GroupId}.");
        if (!string.Equals(member.MemberId, command.MemberId, StringComparison.Ordinal))
            return Refused(command, StreamsGroupErrorStatus.FencedInstanceId, $"Static member {command.MemberId} was fenced by member {member.MemberId}.");

        if (command.ShutdownApplication)
            group.ShutdownRequestedBy = member.MemberId;
        if (command.MemberEpoch == LeaveStaticEpoch)
        {
            // Its tasks are kept for it until its session runs out.
            member.MemberEpoch = LeaveStaticEpoch;
            member.State = StreamsMemberState.Stable;
            member.ActivePendingRevocation = [];
            member.StandbyPendingRevocation = [];
            member.RevocationDeadline = null;
            member.LastHeartbeat = _time.GetUtcNow();
        }
        else
        {
            Remove(group, member);
            NewAssignment(group);
        }
        LogMemberLeft(group.GroupId, member.MemberId);
        return new StreamsHeartbeatResult { MemberId = command.MemberId, MemberEpoch = command.MemberEpoch };
    }

    private static void Remove(StreamsGroupState group, StreamsGroupMember member)
    {
        group.Members.Remove(member.MemberId);
        if (member.UserEndpoint is not null)
            group.EndpointInformationEpoch++;
        if (group.Members.Count == 0)
            group.ShutdownRequestedBy = null; // the application has stopped, and may be started again
    }

    // True when members were removed, and the tasks were given out anew.
    private bool RemoveSilentMembers(StreamsGroupState group)
    {
        var now = _time.GetUtcNow();
        var silent = group.Members.Values.Where(m => now - m.LastHeartbeat > _settings.SessionTimeout || now > m.RevocationDeadline).ToList();
        foreach (var member in silent)
        {
            Remove(group, member);
            LogMemberRemoved(group.GroupId, member.MemberId);
        }
        if (silent.Count > 0)
            NewAssignment(group);
        return silent.Count > 0;
    }

    private void SetRevocationDeadline(StreamsGroupMember member)
        => member.RevocationDeadline = member.State != StreamsMemberState.UnrevokedTasks || member.RebalanceTimeoutMs < 0
            ? null
            : member.RevocationDeadline ?? _time.GetUtcNow().AddMilliseconds(member.RebalanceTimeoutMs);

    /// <inheritdoc />
    public async Task SweepStaleMembersAsync(CancellationToken cancellationToken)
    {
        List<string> groupIds;
        lock (_state.SyncRoot)
            groupIds = [.. _state.Groups.Keys];

        foreach (var groupId in groupIds)
        {
            await _state.ChangeAsync(
                groupId, () => _state.Current(groupId) is { } group && RemoveSilentMembers(group), _ => false, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public StreamsTopologyDescriptionResult UpdateTopologyDescription(StreamsTopologyDescriptionCommand command)
    {
        if (string.IsNullOrEmpty(command.MemberId))
            return new(StreamsGroupErrorStatus.InvalidRequest, "MemberId can't be empty.");
        if (string.IsNullOrEmpty(command.GroupId))
            return new(StreamsGroupErrorStatus.InvalidRequest, "GroupId can't be empty.");
        switch (_offsets.OwnershipOf(command.GroupId))
        {
            case CoordinatorOwnership.NotOwned:
                return new(StreamsGroupErrorStatus.NotCoordinator, $"This broker does not coordinate group {command.GroupId}.");
            case CoordinatorOwnership.Loading:
                return new(StreamsGroupErrorStatus.CoordinatorLoadInProgress);
        }

        lock (_state.SyncRoot)
        {
            // A group that is gone is answered as a member that is: the client joins again either way.
            if (_state.Current(command.GroupId) is not { } group || !group.Members.ContainsKey(command.MemberId))
                return new(StreamsGroupErrorStatus.UnknownMember, $"Member {command.MemberId} is not a member of group {command.GroupId}.");
            if (group.Topology?.Epoch != command.TopologyEpoch)
                return new(StreamsGroupErrorStatus.InvalidTopologyEpoch,
                    $"Topology epoch {command.TopologyEpoch} does not match the group's current topology epoch {group.Topology?.Epoch}.");
            group.Description = (command.TopologyEpoch, command.Description);
            return new(StreamsGroupErrorStatus.None);
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<StreamsGroupDescription> Describe(IReadOnlyList<string> groupIds)
    {
        lock (_state.SyncRoot)
            return [.. groupIds.Select(Describe)];
    }

    private StreamsGroupDescription Describe(string groupId)
    {
        switch (_offsets.OwnershipOf(groupId))
        {
            case CoordinatorOwnership.NotOwned:
                return new StreamsGroupDescription { GroupId = groupId, Error = StreamsGroupErrorStatus.NotCoordinator };
            case CoordinatorOwnership.Loading:
                return new StreamsGroupDescription { GroupId = groupId, Error = StreamsGroupErrorStatus.CoordinatorLoadInProgress };
        }
        if (_state.Current(groupId) is not { } group)
            return new StreamsGroupDescription { GroupId = groupId, Error = StreamsGroupErrorStatus.GroupNotFound };

        return new StreamsGroupDescription
        {
            GroupId = groupId,
            Phase = PhaseOf(group),
            GroupEpoch = group.GroupEpoch,
            AssignmentEpoch = group.AssignmentEpoch,
            Topology = group.Topology is { } topology ? StreamsTopologyConfiguration.Of(topology, PartitionsOf).Topology : null,
            AssignorName = StreamsTaskAssignor.Name,
            TopologyDescription = group.Description is { } described && described.TopologyEpoch == group.Topology?.Epoch ? described.Description : null,
            Members = [.. group.Members.Values.Select(m => new StreamsGroupMemberDescription
            {
                MemberId = m.MemberId,
                MemberEpoch = m.MemberEpoch,
                InstanceId = m.InstanceId,
                RackId = m.RackId,
                ClientId = m.ClientId,
                ClientHost = m.ClientHost,
                TopologyEpoch = m.TopologyEpoch,
                ProcessId = m.ProcessId,
                UserEndpoint = m.UserEndpoint,
                ClientTags = [.. m.ClientTags],
                TaskOffsets = m.TaskOffsets,
                TaskEndOffsets = m.TaskEndOffsets,
                ActiveTasks = ToAssignments(m.Active.Keys),
                StandbyTasks = ToAssignments(m.Standby),
                TargetActiveTasks = ToAssignments(m.TargetActive),
                TargetStandbyTasks = ToAssignments(m.TargetStandby),
            })],
        };
    }

    private static StreamsGroupPhase PhaseOf(StreamsGroupState group)
    {
        if (group.Members.Count == 0)
            return StreamsGroupPhase.Empty;
        if (group.ValidatedTopologyEpoch != group.Topology?.Epoch)
            return StreamsGroupPhase.NotReady;
        return group.Members.Values.All(m => m.IsAway || (m.State == StreamsMemberState.Stable && m.MemberEpoch == group.AssignmentEpoch))
            ? StreamsGroupPhase.Stable
            : StreamsGroupPhase.Reconciling;
    }

    /// <inheritdoc />
    public IReadOnlyList<GroupListing> ListGroups(IReadOnlyList<string>? statesFilter)
        => [.. _state.All().Select(group => new GroupListing(group.GroupId, "streams", PhaseOf(group).ToString(), "streams"))
            .Where(listing => statesFilter is not { Count: > 0 } || statesFilter.Contains(listing.GroupState, StringComparer.OrdinalIgnoreCase))];

    /// <summary>
    /// All groups with the source topics of their topology — the Streams view for the
    /// schema impact analysis (#13). The broker does not know sink topics: the wire protocol
    /// carries only subtopology sources, final .To() sinks stay on the client side.
    /// </summary>
    public IReadOnlyList<(string GroupId, IReadOnlyList<string> SourceTopics)> ListApplications()
        => [.. _state.All().Where(g => g.Topology is not null).Select(g => (g.GroupId,
            (IReadOnlyList<string>)[.. g.Topology!.Subtopologies.SelectMany(s => s.SourceTopics).Distinct(StringComparer.Ordinal)]))];

    /// <inheritdoc />
    public ConsumerGroupFenceStatus ValidateMemberForOffsetOperation(string groupId, string? memberId, int memberEpoch)
    {
        lock (_state.SyncRoot)
        {
            if (_state.Current(groupId) is not { } group)
                return ConsumerGroupFenceStatus.NotAV2Group;
            // An admin client sets the offsets of an application that is stopped.
            if (memberEpoch < 0 && group.Members.Count == 0)
                return ConsumerGroupFenceStatus.Ok;
            if (string.IsNullOrEmpty(memberId) || !group.Members.TryGetValue(memberId, out var member))
                return ConsumerGroupFenceStatus.UnknownMember;
            return memberEpoch > member.MemberEpoch ? ConsumerGroupFenceStatus.StaleEpoch : ConsumerGroupFenceStatus.Ok;
        }
    }

    /// <inheritdoc />
    public bool IsPartitionAssignmentValid(string groupId, string? memberId, int memberEpoch, string topic, int partition)
    {
        lock (_state.SyncRoot)
        {
            if (_state.Current(groupId) is not { } group)
                return false;
            if (memberEpoch < 0 && group.Members.Count == 0)
                return true;
            if (string.IsNullOrEmpty(memberId) || !group.Members.TryGetValue(memberId, out var member))
                return false;
            if (memberEpoch == member.MemberEpoch)
                return true;

            return group.Topology is { } topology && ReadersOf(topology, topic).Select(s => new StreamsTask(s.SubtopologyId, partition)).Any(task =>
                (member.Active.TryGetValue(task, out var since) || member.ActivePendingRevocation.TryGetValue(task, out since)) && since <= memberEpoch);
        }
    }

    /// <inheritdoc />
    public bool IsSubscribedTo(string groupId, string topic)
    {
        lock (_state.SyncRoot)
            return _state.Current(groupId) is { Members.Count: > 0, Topology: { } topology } && ReadersOf(topology, topic).Any();
    }

    private static IEnumerable<StreamsSubtopology> ReadersOf(StreamsTopology topology, string topic)
        => topology.Subtopologies.Where(s =>
            s.SourceTopics.Contains(topic) || s.RepartitionSourceTopics.Any(t => string.Equals(t.Name, topic, StringComparison.Ordinal)));

    /// <inheritdoc />
    public Task<ConsumerGroupErrorStatus?> DeleteGroupAsync(string groupId, CancellationToken cancellationToken)
        => _state.DeleteAsync(groupId, group => group.Members.Count, cancellationToken);

    // Which instance can be asked for which partitions: those its tasks read, as a client knows them from its topology.
    private static List<StreamsEndpointPartitions> Endpoints(StreamsGroupState group, StreamsTopologyConfiguration configuration)
    {
        if (!configuration.IsReady)
            return [];
        var subtopologies = configuration.Topology.Subtopologies.ToDictionary(s => s.SubtopologyId, StringComparer.Ordinal);
        return
        [
            .. group.Members.Values.Where(m => m.UserEndpoint is not null).OrderBy(m => m.MemberId, StringComparer.Ordinal)
                .Select(m => new StreamsEndpointPartitions(m.UserEndpoint!, Read(m.Active.Keys), Read(m.Standby))),
        ];

        List<StreamsTopicPartitions> Read(IEnumerable<StreamsTask> tasks) =>
        [
            .. tasks.SelectMany(task => subtopologies[task.Subtopology].SourceTopics
                    .Concat(subtopologies[task.Subtopology].RepartitionSourceTopics.Select(t => t.Name)).Select(topic => (Topic: topic, task.Partition)))
                .GroupBy(read => read.Topic, read => read.Partition, StringComparer.Ordinal)
                .OrderBy(topic => topic.Key, StringComparer.Ordinal)
                .Select(topic => new StreamsTopicPartitions(topic.Key, [.. topic.Distinct().Order()])),
        ];
    }

    private static (HashSet<StreamsTask> Active, HashSet<StreamsTask> Standby)? OwnedOf(StreamsHeartbeatCommand command)
        => command.MemberEpoch == JoinEpoch
            ? ([], []) // who joins has nothing
            : command.ActiveTasks is null ? null : (Tasks(command.ActiveTasks), Tasks(command.StandbyTasks));

    private static HashSet<StreamsTask> Tasks(IReadOnlyList<StreamsTaskAssignment>? assignments)
        => [.. (assignments ?? []).SelectMany(a => a.Partitions.Select(p => new StreamsTask(a.SubtopologyId, p)))];

    private static List<StreamsTaskAssignment> ToAssignments(IEnumerable<StreamsTask> tasks) =>
    [
        .. tasks.GroupBy(t => t.Subtopology, t => t.Partition, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal)
            .Select(g => new StreamsTaskAssignment(g.Key, [.. g.Order()])),
    ];

    // The member's tasks in a form two moments can be compared in.
    private static string Assigned(StreamsGroupMember member)
        => string.Join(' ', ToAssignments(member.Active.Keys).Select(Named)) + '/' + string.Join(' ', ToAssignments(member.Standby).Select(Named));

    private static string Named(StreamsTaskAssignment tasks) => $"{tasks.SubtopologyId}:{string.Join(',', tasks.Partitions)}";

    private static StreamsGroupErrorStatus StatusOf(StateWriteStatus written) => written switch
    {
        StateWriteStatus.NotCoordinator => StreamsGroupErrorStatus.NotCoordinator,
        StateWriteStatus.LoadInProgress => StreamsGroupErrorStatus.CoordinatorLoadInProgress,
        _ => StreamsGroupErrorStatus.CoordinatorNotAvailable,
    };

    private static StreamsHeartbeatResult Refused(StreamsHeartbeatCommand command, StreamsGroupErrorStatus error, string? message)
        => new() { Error = error, ErrorMessage = message, MemberId = command.MemberId ?? string.Empty, MemberEpoch = command.MemberEpoch };

    [LoggerMessage(Level = LogLevel.Information, Message = "Streams group {GroupId} created")]
    private partial void LogGroupCreated(string groupId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Streams group {GroupId}: member {MemberId} joined")]
    private partial void LogMemberJoined(string groupId, string memberId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Streams group {GroupId}: member {MemberId} left")]
    private partial void LogMemberLeft(string groupId, string memberId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Streams group {GroupId}: member {MemberId} removed, it sent no heartbeat or did not give its tasks up in time")]
    private partial void LogMemberRemoved(string groupId, string memberId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Streams group {GroupId}, epoch {Epoch}: {Tasks} tasks given to {Members} members")]
    private partial void LogAssigned(string groupId, int epoch, int tasks, int members);

    [LoggerMessage(Level = LogLevel.Information, Message = "Streams group {GroupId}: internal topic {Topic} created with {Partitions} partitions")]
    private partial void LogInternalTopicCreated(string groupId, string topic, int partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Streams group {GroupId}: internal topic {Topic} was not created")]
    private partial void LogInternalTopicNotCreated(string groupId, string topic, Exception ex);
}
