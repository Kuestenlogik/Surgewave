using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

public sealed partial class MetadataStateMachine
{
    // How many deleted topics a snapshot names. A broker that was away while more were deleted keeps what it holds of
    // the others on its disk.
    private const int DeletedTopicsKept = 10_000;

    // What a snapshot says is gone: a broker that comes back has data of it that the log's entries told it to let go.
    // Kept by the state machine that makes a snapshot only.
    private readonly Forgotten? _forgotten;

    private sealed class Forgotten
    {
        public List<DeletedTopicImage> Topics { get; } = [];

        public SortedSet<int> Brokers { get; } = [];
    }

    // A state machine of the log alone: no broker, no replicas and no disk behind it.
    private MetadataStateMachine(ClusterState state)
        : this(
            NullLogger<MetadataStateMachine>.Instance,
            state,
            new ClusterMembershipService(clusterIdManager: null, state, NullLogger<ClusterMembershipService>.Instance))
    {
        _forgotten = new Forgotten();
    }

    /// <inheritdoc/>
    public byte[] Snapshot(byte[]? before, IReadOnlyList<RaftLogEntry> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);

        // By the very code that applies the entries on every broker, on a state of its own.
        var machine = new MetadataStateMachine(new ClusterState());
        if (before is not null)
            machine.Restore(before);
        foreach (var entry in entries)
            machine.Apply(entry);
        return machine.Describe();
    }

    private byte[] Describe()
    {
        var brokers = new List<BrokerImage>();
        foreach (var registration in _membership.Registrations())
        {
            if (_clusterState.GetBroker(registration.BrokerId) is not { } node)
                continue;
            brokers.Add(new BrokerImage(
                new BrokerRegisteredCommand(
                    node.BrokerId, node.Host, node.Port, node.Rack, registration.IncarnationId, node.InterBrokerProtocol,
                    node.HasExplicitReplicationPort ? node.ReplicationPort : 0, node.DirectoryId, node.Listeners),
                registration.BrokerEpoch,
                registration.IsFenced));
        }

        var snapshot = new MetadataSnapshot
        {
            ClusterId = _clusterState.ClusterId,
            Brokers = brokers,
            RemovedBrokers = [.. _forgotten!.Brokers],
            Topics = [.. _clusterState.Topics.Values
                .OrderBy(t => t.Name, StringComparer.Ordinal)
                .Select(t => new TopicImage(t.Name, t.TopicId, t.PartitionCount, t.ReplicationFactor, Ordered(t.Config), t.CreatedAt))],
            DeletedTopics = _forgotten.Topics,
            Partitions = [.. _clusterState.PartitionStates
                .OrderBy(p => p.Key.Topic, StringComparer.Ordinal).ThenBy(p => p.Key.Partition)
                .Select(p => new PartitionImage(
                    p.Key.Topic, p.Key.Partition, p.Value.LeaderBrokerId, p.Value.LeaderEpoch, p.Value.Replicas, p.Value.Isr,
                    p.Value.MinInSyncReplicas, p.Value.AddingReplicas, p.Value.RemovingReplicas))],
            GroupConfigs = _clusterState.GroupConfigs
                .Where(g => g.Value.Count > 0)
                .OrderBy(g => g.Key, StringComparer.Ordinal)
                .ToDictionary(g => g.Key, g => Ordered(g.Value), StringComparer.Ordinal),
        };

        return JsonSerializer.SerializeToUtf8Bytes(snapshot, ClusteringJsonContext.Default.MetadataSnapshot);
    }

    // The same entries are the same bytes on every broker.
    private static Dictionary<string, string> Ordered(IEnumerable<KeyValuePair<string, string>> configs) =>
        configs.OrderBy(c => c.Key, StringComparer.Ordinal).ToDictionary(StringComparer.Ordinal);

    /// <inheritdoc/>
    /// <remarks>
    /// What is the same already stays as it is, and what is not has the same consequences on this broker as the entries
    /// would have had: it takes over and follows partitions, lets go of those that are not its any more, and deletes
    /// what it holds of a deleted topic.
    /// </remarks>
    public void Restore(byte[] snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        MetadataSnapshot image;
        try
        {
            image = JsonSerializer.Deserialize(snapshot, ClusteringJsonContext.Default.MetadataSnapshot)
                ?? throw new InvalidDataException("The snapshot of the metadata log says nothing.");
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException("The snapshot of the metadata log cannot be read.", ex);
        }

        if (image.ClusterId is not null)
            _membership.ApplyReplicatedClusterId(image.ClusterId);

        RestoreBrokers(image);
        RestoreTopics(image);
        RestoreGroupConfigs(image.GroupConfigs);

        if (_forgotten is not null)
        {
            _forgotten.Topics.AddRange(image.DeletedTopics);
            _forgotten.Brokers.UnionWith(image.RemovedBrokers);
        }

        _transitions?.EnqueueForeignReplicas();
        LogSnapshotRestored(image.Brokers.Count, image.Topics.Count, image.Partitions.Count);
    }

    private void RestoreBrokers(MetadataSnapshot image)
    {
        var registered = image.Brokers.Select(b => b.Registration.BrokerId).ToHashSet();
        foreach (var known in _membership.Registrations())
        {
            if (!registered.Contains(known.BrokerId))
                _membership.ApplyReplicatedRemoval(known.BrokerId);
        }

        foreach (var removed in image.RemovedBrokers)
            _membership.ApplyReplicatedRemoval(removed);

        foreach (var broker in image.Brokers)
        {
            Register(broker.Registration, broker.Epoch);
            _membership.ApplyReplicatedFence(broker.Registration.BrokerId, broker.Epoch, broker.Fenced);
        }
    }

    private void RestoreTopics(MetadataSnapshot image)
    {
        var topics = image.Topics.ToDictionary(t => t.Name, StringComparer.Ordinal);
        foreach (var known in _clusterState.Topics.Values)
        {
            if (!topics.TryGetValue(known.Name, out var topic) || topic.TopicId != known.TopicId)
                Forget(known);
        }

        // As the entries do it: a new topic before its partitions, and the partitions a topic is given before its count.
        foreach (var topic in image.Topics)
        {
            if (_clusterState.GetTopic(topic.Name) is not null)
                continue;
            _beingLetGo.TryRemove(topic.Name, out _);
            _clusterState.AddTopic(new TopicMetadata
            {
                Name = topic.Name,
                TopicId = topic.TopicId,
                PartitionCount = topic.PartitionCount,
                ReplicationFactor = topic.ReplicationFactor,
                Config = topic.Config,
                CreatedAt = topic.CreatedAt,
            });
        }

        // Before anything is done with a topic that was created again under the name of a deleted one: the data here is
        // the deleted one's.
        _transitions?.EnqueueDeletedTopics(image.DeletedTopics);

        foreach (var partition in image.Partitions)
            RestorePartition(partition);

        foreach (var topic in image.Topics)
        {
            _clusterState.ExtendTopic(topic.Name, topic.PartitionCount);

            var known = _clusterState.GetTopic(topic.Name)!.Config;
            var set = topic.Config.Where(c => !known.TryGetValue(c.Key, out var value) || value != c.Value).ToDictionary();
            var removed = known.Keys.Where(name => !topic.Config.ContainsKey(name)).ToList();
            if ((set.Count > 0 || removed.Count > 0) && _clusterState.ChangeTopicConfig(topic.Name, set, removed))
                _transitions?.EnqueueTopicConfigChange(topic.Name);
        }
    }

    private void RestorePartition(PartitionImage partition)
    {
        var tp = new TopicPartition { Topic = partition.Topic, Partition = partition.Partition };
        var (before, leader, epoch) = _clusterState.TakePartition(
            tp, partition.Leader, partition.LeaderEpoch, partition.Replicas, partition.Isr, partition.MinIsr, partition.Adding,
            partition.Removing);

        // Out of the partition first, as a broker that is no replica is told nothing of its leaders.
        _transitions?.EnqueueReplicaChange(tp, partition.Leader, partition.LeaderEpoch, before, partition.Replicas);
        if (leader != partition.Leader || epoch != partition.LeaderEpoch)
        {
            _transitions?.EnqueueLeadershipChange(
                tp, partition.Leader, partition.LeaderEpoch, partition.Replicas, TopicIdOf(partition.Topic));
        }
    }

    private void RestoreGroupConfigs(Dictionary<string, Dictionary<string, string>> groups)
    {
        foreach (var (group, configs) in _clusterState.GroupConfigs.ToList())
        {
            var kept = groups.GetValueOrDefault(group);
            foreach (var name in configs.Keys)
            {
                if (kept is null || !kept.ContainsKey(name))
                    _clusterState.SetGroupConfig(group, name, null);
            }
        }

        foreach (var (group, configs) in groups)
        {
            foreach (var (name, value) in configs)
                _clusterState.SetGroupConfig(group, name, value);
        }
    }
}

/// <summary>
/// What the entries of the metadata log up to one of them say (#354), as the data of a <see cref="RaftSnapshot"/>.
/// </summary>
internal sealed class MetadataSnapshot
{
    /// <summary>The cluster's id (#203), or null before a controller wrote one.</summary>
    public string? ClusterId { get; init; }

    public List<BrokerImage> Brokers { get; init; } = [];

    /// <summary>The brokers that were removed: one that is named in a broker's configuration is not taken from there.</summary>
    public List<int> RemovedBrokers { get; init; } = [];

    public List<TopicImage> Topics { get; init; } = [];

    /// <summary>The topics deleted last, for a broker that was away meanwhile and holds data of them.</summary>
    public List<DeletedTopicImage> DeletedTopics { get; init; } = [];

    public List<PartitionImage> Partitions { get; init; } = [];

    /// <summary>The groups' dynamic configs (#228), by group and name.</summary>
    public Dictionary<string, Dictionary<string, string>> GroupConfigs { get; init; } = [];
}

/// <summary>A registered broker: what its entry said, its epoch, which is that entry's index, and whether it is fenced.</summary>
internal sealed record BrokerImage(BrokerRegisteredCommand Registration, long Epoch, bool Fenced);

internal sealed record TopicImage(
    string Name, Guid TopicId, int PartitionCount, short ReplicationFactor, Dictionary<string, string> Config, DateTime CreatedAt);

internal sealed record DeletedTopicImage(string Name, Guid TopicId);

internal sealed record PartitionImage(
    string Topic, int Partition, int Leader, int LeaderEpoch, List<int> Replicas, List<int> Isr, int MinIsr, List<int> Adding,
    List<int> Removing);
