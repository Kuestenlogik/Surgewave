using System.Collections.Concurrent;
using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// State machine that applies committed Raft log entries to the cluster metadata.
/// Maintains the cluster state (topics, partitions, brokers, ISR).
/// </summary>
public sealed partial class MetadataStateMachine : IRaftStateMachine
{
    private readonly ILogger<MetadataStateMachine> _logger;
    private readonly ClusterState _clusterState;
    private readonly ClusterMembershipService _membership;
    private readonly Replication.ReplicationTransitionQueue? _transitions;

    /// <param name="transitions">
    /// Carries out the replication transitions a committed entry implies (#165). Null in
    /// tests and wherever the log is applied without a replica manager; the apply then does
    /// what it always did — update cluster state — and the broker acts on controller pushes.
    /// </param>
    public MetadataStateMachine(
        ILogger<MetadataStateMachine> logger,
        ClusterState clusterState,
        ClusterMembershipService membership,
        Replication.ReplicationTransitionQueue? transitions = null)
    {
        _logger = logger;
        _clusterState = clusterState;
        _membership = membership;
        _transitions = transitions;
    }

    public void Apply(RaftLogEntry entry)
    {
        try
        {
            switch (entry.CommandType)
            {
                case MetadataCommandType.Noop:
                    // No-op, used for leader confirmation
                    break;

                case MetadataCommandType.BrokerRegistered:
                    ApplyBrokerRegistered(entry);
                    break;

                case MetadataCommandType.BrokerRemoved:
                    ApplyBrokerRemoved(entry.Data);
                    break;

                case MetadataCommandType.TopicCreated:
                    ApplyTopicCreated(entry.Data);
                    break;

                case MetadataCommandType.TopicDeleted:
                    ApplyTopicDeleted(entry.Data);
                    break;

                case MetadataCommandType.PartitionAssigned:
                    ApplyPartitionAssigned(entry.Data);
                    break;

                case MetadataCommandType.IsrChanged:
                    ApplyIsrChanged(entry.Data);
                    break;

                case MetadataCommandType.LeaderChanged:
                    ApplyLeaderChanged(entry.Data);
                    break;

                case MetadataCommandType.ConfigChanged:
                    ApplyConfigChanged(entry.Data);
                    break;

                case MetadataCommandType.GroupConfigChanged:
                    ApplyGroupConfigChanged(entry.Data);
                    break;

                case MetadataCommandType.ClusterIdSet:
                    ApplyClusterIdSet(entry.Data);
                    break;

                case MetadataCommandType.PartitionsAdded:
                    ApplyPartitionsAdded(entry.Data);
                    break;

                case MetadataCommandType.BrokerFenceChanged:
                    ApplyBrokerFenceChanged(entry.Data);
                    break;

                case MetadataCommandType.VoterChange:
                    // The voters of the log are the Raft node's to take, from the moment the entry is in its log
                    // (#341); nothing of the cluster's metadata changes with it.
                    break;

                default:
                    LogUnknownCommandType(entry.CommandType, entry.Index);
                    break;
            }
        }
        catch (Exception ex)
        {
            LogApplyError(entry.CommandType, entry.Index, ex);
        }
    }

    public Task<byte[]> CreateSnapshotAsync(CancellationToken ct)
    {
        var snapshot = new MetadataSnapshot
        {
            Brokers = _clusterState.Brokers.Values.ToList(),
            Topics = _clusterState.Topics.Values.ToList(),
            PartitionStates = _clusterState.PartitionStates
                .Select(kv => new PartitionStateSnapshot
                {
                    Topic = kv.Key.Topic,
                    Partition = kv.Key.Partition,
                    State = kv.Value
                })
                .ToList(),
            ControllerId = _clusterState.ControllerId,
            ControllerEpoch = _clusterState.ControllerEpoch,
            GroupConfigs = _clusterState.GroupConfigs.ToDictionary(
                g => g.Key, g => new Dictionary<string, string>(g.Value, StringComparer.Ordinal), StringComparer.Ordinal),
            ClusterId = _clusterState.ClusterId,
        };

        var json = JsonSerializer.SerializeToUtf8Bytes(snapshot, ClusteringJsonContext.Default.MetadataSnapshot);
        return Task.FromResult(json);
    }

    public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct)
    {
        var data = JsonSerializer.Deserialize(snapshot, ClusteringJsonContext.Default.MetadataSnapshot);
        if (data == null)
            return Task.CompletedTask;

        // Clear existing state
        _clusterState.Clear();

        // Restore brokers
        foreach (var broker in data.Brokers)
        {
            _clusterState.AddBroker(broker);
        }

        // Restore topics
        foreach (var topic in data.Topics)
        {
            _clusterState.AddTopic(topic);
        }

        // Restore partition states
        foreach (var ps in data.PartitionStates)
        {
            var tp = new TopicPartition { Topic = ps.Topic, Partition = ps.Partition };
            _clusterState.SetPartitionState(tp, ps.State);
        }

        _clusterState.ControllerId = data.ControllerId;
        _clusterState.ControllerEpoch = data.ControllerEpoch;

        foreach (var (groupId, configs) in data.GroupConfigs)
            foreach (var (name, value) in configs)
                _clusterState.SetGroupConfig(groupId, name, value);

        if (data.ClusterId is not null)
            _membership.ApplyReplicatedClusterId(data.ClusterId);

        LogSnapshotRestored(data.Brokers.Count, data.Topics.Count, data.PartitionStates.Count);

        return Task.CompletedTask;
    }

    private void ApplyBrokerRegistered(RaftLogEntry entry)
    {
        var cmd = JsonSerializer.Deserialize(entry.Data, ClusteringJsonContext.Default.BrokerRegisteredCommand);
        if (cmd == null) return;

        // #72 Inc5 — in Raft mode the broker epoch is the committed log INDEX: durable, replicated and
        // strictly monotone across failover (KRaft parity), so no node-local composed mint is needed.
        // Rebuild the membership store on replay through the shared authority (UpdateBroker-merge, never
        // an AddBroker-clobber that would drop a discovered replication port). Idempotent on re-apply.
        _membership.ApplyReplicatedRegistration(
            cmd.BrokerId, cmd.IncarnationId, epoch: entry.Index, cmd.Host, cmd.Port, cmd.Rack,
            cmd.InterBrokerProtocol, cmd.ReplicationPort == 0 ? null : cmd.ReplicationPort, cmd.DirectoryId, cmd.Listeners);

        LogBrokerRegistered(cmd.BrokerId, cmd.Host, cmd.Port);
    }

    private void ApplyBrokerRemoved(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.BrokerRemovedCommand);
        if (cmd == null) return;

        // Through membership, not straight into cluster state: this used to drop the node
        // and leave the registration behind, so the broker was gone from the metadata
        // while its epoch bookkeeping still claimed it (#129). The membership service owns
        // both halves, exactly as it does for a registration.
        _membership.ApplyReplicatedRemoval(cmd.BrokerId);
        LogBrokerRemoved(cmd.BrokerId);
    }

    private void ApplyTopicCreated(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.TopicCreatedCommand);
        if (cmd == null) return;

        var topic = new TopicMetadata
        {
            Name = cmd.Name,
            TopicId = cmd.TopicId,
            PartitionCount = cmd.PartitionCount,
            ReplicationFactor = cmd.ReplicationFactor,
            Config = cmd.Config ?? [],
            CreatedAt = DateTime.UtcNow
        };

        _beingLetGo.TryRemove(cmd.Name, out _);
        _clusterState.AddTopic(topic);
        foreach (var assignment in cmd.Assignments ?? [])
            Assign(cmd.Name, assignment.Partition, assignment.Replicas, assignment.MinIsr, assignment.Isr, assignment.Leader);
        LogTopicCreated(cmd.Name, cmd.PartitionCount, cmd.ReplicationFactor);
    }

    private void ApplyTopicDeleted(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.TopicDeletedCommand);
        if (cmd == null) return;

        // The topic that was asked to be deleted, and not one created since under its name.
        if (_clusterState.GetTopic(cmd.Name) is not { } topic || (cmd.TopicId != Guid.Empty && cmd.TopicId != topic.TopicId))
            return;

        _clusterState.RemoveTopic(cmd.Name);
        if (_transitions is not null)
        {
            _beingLetGo[cmd.Name] = topic.TopicId;
            _transitions.EnqueueTopicDeletion(cmd.Name, topic.TopicId);
            _ = ForgetWhenLetGoAsync(_transitions, cmd.Name, topic.TopicId);
        }
        LogTopicDeleted(cmd.Name);
    }

    // The topics deleted in the log whose deletion this broker has yet to carry out. A transition of such a topic that
    // was under way when the deletion was applied writes the state of its partition again, so the state does not tell.
    private readonly ConcurrentDictionary<string, Guid> _beingLetGo = new(StringComparer.Ordinal);

    private async Task ForgetWhenLetGoAsync(ReplicationTransitionQueue transitions, string topic, Guid topicId)
    {
        await transitions.WhenCarriedOutAsync(CancellationToken.None).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _beingLetGo.TryRemove(KeyValuePair.Create(topic, topicId));
    }

    private void ApplyPartitionsAdded(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.PartitionsAddedCommand);
        if (cmd == null) return;

        // The assignments first: whoever sees the topic's new count finds every partition up to it assigned.
        foreach (var assignment in cmd.Assignments)
            Assign(cmd.Topic, assignment.Partition, assignment.Replicas, assignment.MinIsr, assignment.Isr, assignment.Leader);
        _clusterState.ExtendTopic(cmd.Topic, cmd.PartitionCount);
        LogPartitionsAdded(cmd.Topic, cmd.PartitionCount);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Topic} has {PartitionCount} partitions now")]
    private partial void LogPartitionsAdded(string topic, int partitionCount);

    private void ApplyPartitionAssigned(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.PartitionAssignedCommand);
        if (cmd == null) return;

        if (cmd.Adding is not null)
            Reassign(cmd);
        else
            Assign(cmd.Topic, cmd.Partition, cmd.Replicas, cmd.MinIsr, cmd.Isr, cmd.Leader);
    }

    // The replicas of a partition that has some (#249): the leader and its epoch stay, so only the brokers that come
    // in or go out have anything to do.
    private void Reassign(PartitionAssignedCommand cmd)
    {
        var tp = new TopicPartition { Topic = cmd.Topic, Partition = cmd.Partition };
        if (_clusterState.ReassignReplicas(tp, cmd.Replicas, cmd.Adding ?? [], cmd.Removing ?? []) is not { } before
            || _clusterState.GetPartitionState(tp) is not { } state)
        {
            LogReassignmentNotApplied(cmd.Topic, cmd.Partition, string.Join(",", cmd.Replicas));
            return;
        }

        _transitions?.EnqueueReplicaChange(tp, state.LeaderBrokerId, state.LeaderEpoch, before, cmd.Replicas);
        LogPartitionReassigned(
            cmd.Topic, cmd.Partition, string.Join(",", cmd.Replicas), string.Join(",", cmd.Adding ?? []), string.Join(",", cmd.Removing ?? []));
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Partition {Topic}-{Partition} has the replicas [{Replicas}] now, adding [{Adding}], removing [{Removing}]")]
    private partial void LogPartitionReassigned(string topic, int partition, string replicas, string adding, string removing);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The replicas [{Replicas}] of {Topic}-{Partition} are not taken: the partition is unknown, or its leader is not one of them")]
    private partial void LogReassignmentNotApplied(string topic, int partition, string replicas);

    // A partition's replicas, from a topic's creation or a later assignment.
    private void Assign(string topic, int partition, List<int> replicas, int minIsr, List<int>? isr, int? leader)
    {
        var tp = new TopicPartition { Topic = topic, Partition = partition };
        _clusterState.AssignReplicas(tp, replicas, minIsr, isr, leader);

        // The same half ApplyLeaderChanged was missing (#165), in the place a new topic actually
        // goes through: creating one commits TopicCreated and PartitionAssigned and NEVER a
        // LeaderChanged, because AssignReplicas elects the first replica itself. So the assignment
        // IS the initial leadership — and without acting on it, every broker but the proposer knew
        // it was a replica and none of them started fetching. The ISR then stayed at {leader}
        // forever and acks=all could never be satisfied (#176).
        var state = _clusterState.GetPartitionState(tp);
        if (state is not null)
        {
            _transitions?.EnqueueLeadershipChange(tp, state.LeaderBrokerId, state.LeaderEpoch, state.Replicas, TopicIdOf(topic));
        }

        LogPartitionAssigned(topic, partition, string.Join(",", replicas));
    }

    private Guid TopicIdOf(string topic) => _clusterState.GetTopic(topic)?.TopicId ?? Guid.Empty;

    // A decision about a partition that was proposed before its topic was deleted and committed after it: there is
    // nothing left to decide, and taking it would bring the partition back.
    private bool IsOfADeletedTopic(TopicPartition tp)
        => _beingLetGo.ContainsKey(tp.Topic)
            || (_clusterState.GetTopic(tp.Topic) is null && _clusterState.GetPartitionState(tp) is null);

    private void ApplyIsrChanged(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.IsrChangedCommand);
        if (cmd == null) return;

        var tp = new TopicPartition { Topic = cmd.Topic, Partition = cmd.Partition };

        if (IsOfADeletedTopic(tp))
            return;

        // Proposed before a broker was taken out of the partition and committed after it (#249): that broker is not
        // put back.
        var replicas = _clusterState.ReplicasOf(tp);
        var isr = cmd.Isr.Where(broker => replicas.Contains(broker)).ToList();
        _clusterState.UpdateIsr(tp, isr.Count > 0 ? isr : cmd.Isr);
        LogIsrChanged(cmd.Topic, cmd.Partition, string.Join(",", cmd.Isr));
    }

    private void ApplyLeaderChanged(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.LeaderChangedCommand);
        if (cmd == null) return;

        var tp = new TopicPartition { Topic = cmd.Topic, Partition = cmd.Partition };

        if (IsOfADeletedTopic(tp))
            return;

        // No leader is a decision as any other (#253), not a request to find one: the state's own election would
        // take the first ISR member, which is the broker that just failed.
        if (cmd.NewLeader < 0)
        {
            _clusterState.ClearLeader(tp);
        }
        else if (!_clusterState.SetLeader(tp, cmd.NewLeader, cmd.Isr))
        {
            // Proposed before a reassignment took that broker out of the partition and committed after it (#298): the
            // partition stays as it is. The state used to elect another replica by itself here, while the transition
            // below named the broker of the entry.
            LogLeaderIsNoReplica(cmd.Topic, cmd.Partition, cmd.NewLeader);
            return;
        }

        // The half the log apply was missing (#165). Knowing who leads the partition is not
        // the same as acting on it: without this the state is correct on every broker and
        // no follower starts fetching from the new leader, and no new leader takes over.
        // The controller push does both; this is the other one.
        //
        // Replicas come from cluster state rather than the command, because LeaderChanged
        // carries only the new leader — the assignment was committed separately.
        var replicas = _clusterState.GetPartitionState(tp)?.Replicas ?? [];
        _transitions?.EnqueueLeadershipChange(tp, cmd.NewLeader, cmd.LeaderEpoch, replicas, TopicIdOf(cmd.Topic));

        LogLeaderChanged(cmd.Topic, cmd.Partition, cmd.NewLeader, cmd.LeaderEpoch);
    }

    private void ApplyConfigChanged(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.ConfigChangedCommand);
        if (cmd == null) return;

        // The cluster's view, and the broker's own log manager in log order with the replicas it hosts (#119): a
        // replica's broker ran the topic with its own defaults.
        if (!_clusterState.ChangeTopicConfig(cmd.Topic, cmd.Set, cmd.Removed))
            return;
        _transitions?.EnqueueTopicConfigChange(cmd.Topic);

        LogConfigChanged(cmd.Topic, cmd.Set.Count, cmd.Removed.Count);
    }

    private void ApplyGroupConfigChanged(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.GroupConfigChangedCommand);
        if (cmd == null) return;

        _clusterState.SetGroupConfig(cmd.GroupId, cmd.Name, cmd.Value);
        LogGroupConfigChanged(cmd.GroupId, cmd.Name, cmd.Value);
    }

    private void ApplyBrokerFenceChanged(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.BrokerFenceChangedCommand);
        if (cmd == null) return;

        _membership.ApplyReplicatedFence(cmd.BrokerId, cmd.BrokerEpoch, cmd.Fenced);
    }

    private void ApplyClusterIdSet(byte[] data)
    {
        var cmd = JsonSerializer.Deserialize(data, ClusteringJsonContext.Default.ClusterIdSetCommand);
        if (cmd == null) return;

        _membership.ApplyReplicatedClusterId(cmd.ClusterId);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Config {Name} of group {GroupId} is now {Value}")]
    private partial void LogGroupConfigChanged(string groupId, string name, string? value);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Unknown command type {CommandType} at index {Index}")]
    private partial void LogUnknownCommandType(MetadataCommandType commandType, long index);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error applying {CommandType} at index {Index}")]
    private partial void LogApplyError(MetadataCommandType commandType, long index, Exception ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Restored snapshot: {Brokers} brokers, {Topics} topics, {Partitions} partitions")]
    private partial void LogSnapshotRestored(int brokers, int topics, int partitions);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} registered at {Host}:{Port}")]
    private partial void LogBrokerRegistered(int brokerId, string host, int port);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} removed")]
    private partial void LogBrokerRemoved(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Name} created with {Partitions} partitions, RF={ReplicationFactor}")]
    private partial void LogTopicCreated(string name, int partitions, short replicationFactor);

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Name} deleted")]
    private partial void LogTopicDeleted(string name);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Partition {Topic}-{Partition} assigned to [{Replicas}]")]
    private partial void LogPartitionAssigned(string topic, int partition, string replicas);

    [LoggerMessage(Level = LogLevel.Debug, Message = "ISR changed for {Topic}-{Partition}: [{Isr}]")]
    private partial void LogIsrChanged(string topic, int partition, string isr);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "{Topic}-{Partition} stays as it is: broker {BrokerId}, elected in the metadata log, is not a replica of it any more")]
    private partial void LogLeaderIsNoReplica(string topic, int partition, int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Leader changed for {Topic}-{Partition}: leader={Leader}, epoch={Epoch}")]
    private partial void LogLeaderChanged(string topic, int partition, int leader, int epoch);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Config changed for {Topic}: {Set} set, {Removed} removed")]
    private partial void LogConfigChanged(string topic, int set, int removed);
}

#region Metadata Commands

/// <summary>
/// Command to register a new broker. #72 Inc5 appended <c>IncarnationId</c>, <c>InterBrokerProtocol</c>
/// and <c>ReplicationPort</c> (all with defaults) so the raft-log.bin FRAME is unchanged and pre-Inc5
/// entries still deserialize — an older entry replays with IncarnationId=empty, level=0 (Kafka wire)
/// and ReplicationPort=0 (derive from the client port). The broker epoch is NOT carried here; it is
/// the committed log index at apply time. <c>Listeners</c> are the further client listeners (#273), absent for a broker
/// that has only its own.
/// </summary>
public sealed record BrokerRegisteredCommand(
    int BrokerId, string Host, int Port, string? Rack,
    Guid IncarnationId = default, short InterBrokerProtocol = 0, int ReplicationPort = 0, Guid DirectoryId = default,
    IReadOnlyList<ListenerSpec>? Listeners = null);

/// <summary>
/// Command to remove a broker.
/// </summary>
public sealed record BrokerRemovedCommand(int BrokerId);

/// <summary>
/// Command to create a topic.
/// </summary>
/// <remarks>
/// Carries the replica assignment of every partition, so a topic is in the log whole or not at all (#217). The
/// assignments used to follow as one PartitionAssigned entry each, and a controller that lost its leadership between
/// them left a topic with partitions no broker led, which a retried CreateTopics could not repair.
/// </remarks>
public sealed record TopicCreatedCommand(
    string Name,
    Guid TopicId,
    int PartitionCount,
    short ReplicationFactor,
    Dictionary<string, string>? Config,
    List<PartitionAssignment>? Assignments = null
);

/// <summary>The replicas of one partition of a topic being created; the first is its leader.</summary>
/// <param name="Partition">The partition's index.</param>
/// <param name="Replicas">Its replicas, the preferred leader first.</param>
/// <param name="MinIsr">How many replicas have to be in sync for an acks=all produce.</param>
/// <param name="Isr">
/// The replicas a NEW partition starts with in sync (#306): those the controller held to be alive when it assigned
/// them, whose logs are as empty as the leader's. Null in an entry written before 0.8.0, which starts with the leader
/// alone as it did then. Not applied to a partition that exists: its ISR is what its leader reported since.
/// </param>
public sealed record PartitionAssignment(
    int Partition,
    List<int> Replicas,
    int MinIsr,
    List<int>? Isr = null,
    // The replica that leads the new partition where it is not the first: the first that is not fenced (#334).
    int? Leader = null);

/// <summary>
/// Command to delete a topic.
/// </summary>
/// <param name="Name">The topic's name.</param>
/// <param name="TopicId">Its id: a topic created again under the name is another one, and stays.</param>
public sealed record TopicDeletedCommand(string Name, Guid TopicId = default);

/// <summary>
/// Command to give a topic more partitions (#321): the topic's new partition count and the replicas of each new
/// partition.
/// </summary>
public sealed record PartitionsAddedCommand(string Topic, int PartitionCount, List<PartitionAssignment> Assignments);

/// <summary>
/// Command to assign replicas to a partition.
/// </summary>
public sealed record PartitionAssignedCommand(
    string Topic,
    int Partition,
    List<int> Replicas,
    int MinIsr,
    // As PartitionAssignment.Isr: where a new partition starts, null in an entry written before 0.8.0.
    List<int>? Isr = null,
    // As PartitionAssignment.Leader.
    int? Leader = null,
    // The replicas a reassignment brings in and takes out (#249), both empty in the entry that ends it. Null in the
    // assignment of a new partition, and in every entry written before 0.8.0.
    List<int>? Adding = null,
    List<int>? Removing = null
);

/// <summary>
/// Command to change ISR for a partition.
/// </summary>
public sealed record IsrChangedCommand(
    string Topic,
    int Partition,
    List<int> Isr
);

/// <summary>
/// Command to change leader for a partition.
/// </summary>
public sealed record LeaderChangedCommand(
    string Topic,
    int Partition,
    int NewLeader,
    int LeaderEpoch,
    // The in-sync replicas from this change on (#298): of an unclean election, whose leader is the whole ISR. Null where
    // the change leaves them as they are, and in every entry written before 0.8.0.
    List<int>? Isr = null
);

/// <summary>
/// Command to change a topic's configuration (#119): the configs it sets and those it removes, applied as one.
/// </summary>
public sealed record ConfigChangedCommand(
    string Topic,
    Dictionary<string, string> Set,
    List<string> Removed
);

/// <summary>
/// Command to set one dynamic config of a group, or remove it with a null value (#228).
/// </summary>
public sealed record GroupConfigChangedCommand(
    string GroupId,
    string Name,
    string? Value
);

/// <summary>
/// Command to set the cluster's id (#203), written once by the first controller of a cluster.
/// </summary>
public sealed record ClusterIdSetCommand(string ClusterId);

/// <summary>
/// Command that fences or unfences a broker (#320). <paramref name="BrokerEpoch"/> names the registration it is
/// about: a change decided for an incarnation that has re-registered since does not touch the new one.
/// </summary>
public sealed record BrokerFenceChangedCommand(int BrokerId, long BrokerEpoch, bool Fenced);

#endregion

#region Snapshot Types

/// <summary>
/// Snapshot of all cluster metadata for Raft log compaction.
/// </summary>
internal sealed class MetadataSnapshot
{
    public List<BrokerNode> Brokers { get; set; } = [];
    public List<TopicMetadata> Topics { get; set; } = [];
    public List<PartitionStateSnapshot> PartitionStates { get; set; } = [];
    public int ControllerId { get; set; }
    public int ControllerEpoch { get; set; }

    /// <summary>The groups' dynamic configs (#228), by group and name.</summary>
    public Dictionary<string, Dictionary<string, string>> GroupConfigs { get; set; } = [];

    /// <summary>The cluster's id (#203), or null before a controller wrote one.</summary>
    public string? ClusterId { get; set; }
}

/// <summary>
/// Partition state for snapshot.
/// </summary>
internal sealed class PartitionStateSnapshot
{
    public required string Topic { get; set; }
    public int Partition { get; set; }
    public required PartitionState State { get; set; }
}

#endregion
