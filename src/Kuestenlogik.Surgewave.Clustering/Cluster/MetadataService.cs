using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// Provides a unified interface for querying cluster metadata.
/// Abstracts over Raft and non-Raft modes.
/// </summary>
public sealed partial class MetadataService
{
    private readonly ILogger<MetadataService> _logger;
    private readonly ClusterState _clusterState;
    private readonly ClusteringConfig _config;
    private readonly RaftNode? _raftNode;

    /// <summary>Creates the service over the cluster state and, if there is one, the Raft node.</summary>
    public MetadataService(
        ILogger<MetadataService> logger,
        ClusterState clusterState,
        ClusteringConfig config,
        RaftNode? raftNode = null)
    {
        _logger = logger;
        _clusterState = clusterState;
        _config = config;
        _raftNode = raftNode;
    }

    /// <summary>
    /// Current metadata version — the commit index of the metadata log (#163 step 3).
    /// </summary>
    /// <remarks>
    /// A position, not a counter: it says how far this broker has consumed, which is what
    /// makes "is this broker up to date" answerable at all. The local counter it replaced
    /// could only say that something had changed.
    /// </remarks>
    public long MetadataVersion => _raftNode?.CommitIndex ?? 0;

    /// <summary>
    /// Get all brokers in the cluster.
    /// </summary>
    public IReadOnlyList<BrokerNode> GetBrokers()
    {
        return _clusterState.Brokers.Values.ToList();
    }

    /// <summary>
    /// Get a specific broker by ID.
    /// </summary>
    public BrokerNode? GetBroker(int brokerId)
    {
        return _clusterState.GetBroker(brokerId);
    }

    /// <summary>
    /// Get all topics.
    /// </summary>
    public IReadOnlyList<TopicMetadata> GetTopics()
    {
        return _clusterState.Topics.Values.ToList();
    }

    /// <summary>
    /// Get a specific topic by name.
    /// </summary>
    public TopicMetadata? GetTopic(string topicName)
    {
        return _clusterState.GetTopic(topicName);
    }

    /// <summary>
    /// Get partition state for a topic-partition.
    /// </summary>
    public PartitionState? GetPartitionState(TopicPartition tp)
    {
        return _clusterState.GetPartitionState(tp);
    }

    /// <summary>
    /// Get all partition states for a topic.
    /// </summary>
    public IReadOnlyList<PartitionState> GetPartitionStates(string topicName)
    {
        return _clusterState.PartitionStates
            .Where(kv => kv.Key.Topic == topicName)
            .Select(kv => kv.Value)
            .OrderBy(ps => ps.TopicPartition.Partition)
            .ToList();
    }

    /// <summary>
    /// Get the current controller broker ID.
    /// </summary>
    public int ControllerId => _clusterState.ControllerId;

    /// <summary>
    /// Get the current controller epoch.
    /// </summary>
    public int ControllerEpoch => _clusterState.ControllerEpoch;

    /// <summary>
    /// Check if a specific broker is the controller.
    /// </summary>
    public bool IsController(int brokerId)
    {
        return _clusterState.ControllerId == brokerId;
    }

    /// <summary>
    /// Get leader for a partition.
    /// </summary>
    public int GetLeader(TopicPartition tp)
    {
        var state = _clusterState.GetPartitionState(tp);
        return state?.LeaderBrokerId ?? -1;
    }

    /// <summary>
    /// Get ISR for a partition.
    /// </summary>
    public IReadOnlyList<int> GetIsr(TopicPartition tp)
    {
        var state = _clusterState.GetPartitionState(tp);
        return state?.Isr.ToList() ?? [];
    }

    /// <summary>
    /// Get replicas for a partition.
    /// </summary>
    public IReadOnlyList<int> GetReplicas(TopicPartition tp)
    {
        var state = _clusterState.GetPartitionState(tp);
        return state?.Replicas.ToList() ?? [];
    }

    /// <summary>
    /// Check if a broker is in ISR for a partition.
    /// </summary>
    public bool IsInIsr(TopicPartition tp, int brokerId)
    {
        var state = _clusterState.GetPartitionState(tp);
        return state?.Isr.Contains(brokerId) ?? false;
    }

    /// <summary>
    /// Whether the metadata log is wired up on this instance.
    /// </summary>
    /// <remarks>
    /// Always true on a running broker; false only where a MetadataService was built without
    /// one, which is tests and diagnostics.
    /// </remarks>
    public bool IsRaftEnabled => _raftNode != null;

    /// <summary>
    /// Get Raft state information (for diagnostics).
    /// </summary>
    public RaftStateInfo? GetRaftState()
    {
        if (_raftNode == null)
            return null;

        return new RaftStateInfo
        {
            NodeId = _raftNode.NodeId,
            State = _raftNode.State.ToString(),
            CurrentTerm = _raftNode.CurrentTerm,
            LeaderId = _raftNode.LeaderId,
            CommitIndex = _raftNode.CommitIndex,
            LastLogIndex = _raftNode.LastLogIndex,
            IsLeader = _raftNode.IsLeader
        };
    }

    /// <summary>
    /// Get a snapshot of the full cluster metadata.
    /// </summary>
    public ClusterMetadataSnapshot GetSnapshot()
    {
        return new ClusterMetadataSnapshot
        {
            Version = MetadataVersion,
            ControllerId = ControllerId,
            ControllerEpoch = ControllerEpoch,
            Brokers = GetBrokers().ToList(),
            Topics = GetTopics().ToList(),
            Partitions = _clusterState.PartitionStates
                .Select(kv => new PartitionSnapshot
                {
                    Topic = kv.Key.Topic,
                    Partition = kv.Key.Partition,
                    Leader = kv.Value.LeaderBrokerId,
                    LeaderEpoch = kv.Value.LeaderEpoch,
                    Replicas = kv.Value.Replicas.ToList(),
                    Isr = kv.Value.Isr.ToList()
                })
                .OrderBy(p => p.Topic)
                .ThenBy(p => p.Partition)
                .ToList(),
            RaftState = GetRaftState()
        };
    }
}

/// <summary>
/// Information about Raft node state.
/// </summary>
public sealed class RaftStateInfo
{
    /// <summary>The id of the node.</summary>
    public int NodeId { get; init; }

    /// <summary>The role of the node: follower, candidate or leader.</summary>
    public required string State { get; init; }

    /// <summary>The current term.</summary>
    public int CurrentTerm { get; init; }

    /// <summary>The node that leads the term, or <c>null</c> if it is not known.</summary>
    public int? LeaderId { get; init; }

    /// <summary>The index of the last entry a majority holds.</summary>
    public long CommitIndex { get; init; }

    /// <summary>The index of the last entry this node holds.</summary>
    public long LastLogIndex { get; init; }

    /// <summary>Whether this node is the leader.</summary>
    public bool IsLeader { get; init; }
}

/// <summary>
/// Snapshot of cluster metadata.
/// </summary>
public sealed class ClusterMetadataSnapshot
{
    /// <summary>The version of the metadata. It grows with every change.</summary>
    public long Version { get; init; }

    /// <summary>The id of the controller.</summary>
    public int ControllerId { get; init; }

    /// <summary>The epoch of the controller.</summary>
    public int ControllerEpoch { get; init; }

    /// <summary>The brokers of the cluster.</summary>
    public List<BrokerNode> Brokers { get; init; } = [];

    /// <summary>The topics of the cluster.</summary>
    public List<TopicMetadata> Topics { get; init; } = [];

    /// <summary>The partitions of all topics.</summary>
    public List<PartitionSnapshot> Partitions { get; init; } = [];

    /// <summary>The state of the Raft node, or <c>null</c> without one.</summary>
    public RaftStateInfo? RaftState { get; init; }
}

/// <summary>
/// Partition info in a metadata snapshot.
/// </summary>
public sealed class PartitionSnapshot
{
    /// <summary>The topic of the partition.</summary>
    public required string Topic { get; init; }

    /// <summary>The number of the partition.</summary>
    public int Partition { get; init; }

    /// <summary>The broker that leads the partition, or -1.</summary>
    public int Leader { get; init; }

    /// <summary>The epoch of the leader. It grows with every new leader.</summary>
    public int LeaderEpoch { get; init; }

    /// <summary>The brokers that hold a replica, the preferred leader first.</summary>
    public List<int> Replicas { get; init; } = [];

    /// <summary>The brokers whose replica is in sync.</summary>
    public List<int> Isr { get; init; } = [];
}
