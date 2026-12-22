using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Creates and deletes topics and changes their configs through the controller in the metadata log — directly on the controller,
/// through it from any other broker (#207) — and completes once the change has reached this broker. A topic created
/// this way is on every broker and survives a restart (#214); a config changed this way reaches every broker hosting
/// the topic's replicas, and a broker that takes a partition over runs it with the topic's config (#119).
/// </summary>
public sealed class MetadataLogTopics(
    IClusterTopicCreator creator,
    IClusterTopicConfigWriter configWriter,
    ClusterState clusterState,
    LogManager logManager,
    int brokerId,
    Func<int, bool>? isFenced = null)
    : ITopicCreator, ITopicConfigWriter
{
    /// <inheritdoc />
    public async Task<TopicMetadata> CreateTopicAsync(
        string topicName,
        int partitionCount,
        short replicationFactor,
        Dictionary<string, string>? config,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment,
        CancellationToken cancellationToken)
    {
        await ValidateNewTopicAsync(topicName, replicationFactor, replicaAssignment, cancellationToken).ConfigureAwait(false);

        if (!await creator.CreateTopicAsync(topicName, partitionCount, replicationFactor, config, replicaAssignment, cancellationToken).ConfigureAwait(false))
            throw new TopicNotCreatedException(topicName);

        // The controller committed it; this broker applies the metadata log on its own time. Each signal is taken before
        // the look, so a change between the look and the wait is not missed.
        while (true)
        {
            var clusterChanged = clusterState.TopicsChanged;
            var localChanged = logManager.TopicsChanged;
            if (Arrived(topicName) is { } topic)
                return topic;
            await Task.WhenAny(clusterChanged, localChanged).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task ValidateNewTopicAsync(
        string topicName, short replicationFactor, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
    {
        if (clusterState.GetTopic(topicName) is not null || logManager.GetTopicMetadata(topicName) is not null)
            throw new TopicExistsException(topicName);

        await WaitForTheClusterAsync(cancellationToken).ConfigureAwait(false);
        if (clusterState.GetTopic(topicName) is not null)
            throw new TopicExistsException(topicName);

        // A client's own placement names registered brokers only (#202), as Kafka's controller checks; looked at once
        // this broker knows the cluster, so a broker that has just started does not refuse a valid one.
        if (replicaAssignment is not null
            && InvalidReplicaAssignmentException.ForUnknownBroker(replicaAssignment, id => clusterState.GetBroker(id) is not null) is { } unknown)
            throw unknown;

        // Nor a partition none of whose replicas can lead it (#334): they are all fenced.
        if (replicaAssignment is not null && isFenced is not null
            && InvalidReplicaAssignmentException.ForFencedBrokers(replicaAssignment, 0, isFenced) is { } fenced)
            throw fenced;

        // Without a placement of the client's the controller places the replicas, one broker each: more replicas
        // than brokers cannot be placed, and are refused as Kafka's controller refuses them (#315) instead of
        // placing fewer. Looked at here as the assignment above is: once this broker knows the cluster.
        if (replicaAssignment is null && replicationFactor > clusterState.Brokers.Count)
            throw new InvalidReplicationFactorException(replicationFactor, clusterState.Brokers.Count);

        // Nor can it place any while no broker may lead (#336); Kafka's controller says the same.
        if (replicaAssignment is null && isFenced is not null && clusterState.Brokers.Keys.All(isFenced))
            throw InvalidReplicationFactorException.ForFencedBrokers(replicationFactor, clusterState.Brokers.Count);
    }

    /// <inheritdoc />
    public TopicMetadata? KnownTopic(string topicName) => clusterState.GetTopic(topicName) ?? logManager.GetTopicMetadata(topicName);

    /// <inheritdoc />
    public IReadOnlyCollection<TopicMetadata> KnownTopics()
        => [.. clusterState.Topics.Values.Concat(logManager.ListTopics().Where(local => clusterState.GetTopic(local.Name) is null))
            .OrderBy(topic => topic.Name, StringComparer.Ordinal)];

    /// <inheritdoc />
    public TopicMetadata? KnownTopic(Guid topicId) => clusterState.GetTopicById(topicId) ?? logManager.GetTopicMetadataById(topicId);

    /// <inheritdoc />
    public async Task DeleteTopicAsync(string topicName, CancellationToken cancellationToken)
    {
        await WaitForTheClusterAsync(cancellationToken).ConfigureAwait(false);

        if (clusterState.GetTopic(topicName) is not { } known)
        {
            // Known to this broker alone, and so to no metadata log.
            if (logManager.GetTopicMetadata(topicName) is not { } local)
                throw new UnknownTopicException(topicName);
            await logManager.DeleteLocalTopicAsync(topicName, local.TopicId, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!await creator.DeleteTopicAsync(topicName, known.TopicId, cancellationToken).ConfigureAwait(false))
            throw new TopicNotDeletedException(topicName);

        // The controller committed it; this broker applies the metadata log on its own time, and deletes its replicas.
        while (true)
        {
            var clusterChanged = clusterState.TopicsChanged;
            var localChanged = logManager.TopicsChanged;
            if (clusterState.GetTopic(topicName)?.TopicId != known.TopicId && logManager.GetTopicMetadata(topicName)?.TopicId != known.TopicId)
                return;
            await Task.WhenAny(clusterChanged, localChanged).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task AddPartitionsAsync(
        string topicName, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
    {
        await ValidateNewPartitionsAsync(topicName, totalPartitions, replicaAssignment, cancellationToken).ConfigureAwait(false);

        if (!await creator.AddPartitionsAsync(topicName, totalPartitions, replicaAssignment, cancellationToken).ConfigureAwait(false))
            throw new TopicNotCreatedException(topicName);

        // The controller committed it; this broker applies the metadata log on its own time.
        while (true)
        {
            var clusterChanged = clusterState.TopicsChanged;
            var localChanged = logManager.TopicsChanged;
            if (clusterState.GetTopic(topicName) is { } grown && grown.PartitionCount >= totalPartitions && Arrived(topicName) is not null)
                return;
            await Task.WhenAny(clusterChanged, localChanged).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task ValidateNewPartitionsAsync(
        string topicName, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
    {
        await WaitForTheClusterAsync(cancellationToken).ConfigureAwait(false);

        if (clusterState.GetTopic(topicName) is not { } known)
            throw new InvalidPartitionsException($"The topic {topicName} does not exist.");
        if (totalPartitions <= known.PartitionCount)
        {
            throw new InvalidPartitionsException(
                $"The topic {topicName} currently has {known.PartitionCount} partition(s); {totalPartitions} would not be an increase.");
        }

        // The new partitions have the replication factor of partition 0, as Kafka's controller gives them
        // (KAFKA-21252), and a client's own placement is checked against it.
        var replicationFactor = (short)clusterState.ReplicasOf(new TopicPartition { Topic = topicName, Partition = 0 }).Count;
        if (replicaAssignment is not null)
        {
            var added = totalPartitions - known.PartitionCount;
            if (replicaAssignment.Count != added)
            {
                throw new InvalidReplicaAssignmentException(
                    $"Attempted to add {added} additional partition(s), but only {replicaAssignment.Count} assignment(s) were specified.");
            }

            if (replicaAssignment.FirstOrDefault(replicas => replicas.Count != replicationFactor) is { } wrong)
            {
                throw new InvalidReplicaAssignmentException(
                    $"The manual partition assignment includes a partition with {wrong.Count} replica(s), but this is not "
                    + $"consistent with previous partitions, which have {replicationFactor} replica(s).");
            }

            if (InvalidReplicaAssignmentException.ForUnknownBroker(replicaAssignment, id => clusterState.GetBroker(id) is not null) is { } unknown)
                throw unknown;
            if (isFenced is not null
                && InvalidReplicaAssignmentException.ForFencedBrokers(replicaAssignment, known.PartitionCount, isFenced) is { } fenced)
                throw fenced;
        }
        else if (replicationFactor > clusterState.Brokers.Count)
        {
            throw new InvalidReplicationFactorException(replicationFactor, clusterState.Brokers.Count);
        }
    }

    /// <inheritdoc />
    public async Task<bool> ChangeTopicConfigAsync(
        string topicName, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed, CancellationToken cancellationToken)
    {
        if (clusterState.GetTopic(topicName) is null)
            return false;

        await WaitForTheClusterAsync(cancellationToken).ConfigureAwait(false);

        if (!await configWriter.ChangeTopicConfigAsync(topicName, set, removed, cancellationToken).ConfigureAwait(false))
            throw new TopicConfigNotChangedException(topicName);

        while (true)
        {
            var clusterChanged = clusterState.TopicsChanged;
            var localChanged = logManager.TopicsChanged;
            if (clusterState.GetTopic(topicName) is not { } known)
                return false; // deleted on the way
            var local = logManager.GetTopicMetadata(topicName);
            if (Holds(known.Config, set, removed) && (local is null || Holds(local.Config, set, removed)))
                return true;
            await Task.WhenAny(clusterChanged, localChanged).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Until a controller is known and this broker is one of the cluster's (#235): a broker that has just started asks
    // before its first election is over, or before it registered itself, and the controller could take nothing. The
    // Connect worker creating its topics at the broker's start failed that way, and the start hung.
    private async Task WaitForTheClusterAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            var changed = clusterState.MembershipChanged;
            if (clusterState.ControllerId >= 0 && clusterState.GetBroker(brokerId) is not null)
                return;
            await changed.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Whether a config has the values set and none of those removed.
    private static bool Holds(IReadOnlyDictionary<string, string> config, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed) =>
        set.All(kv => config.TryGetValue(kv.Key, out var value) && value == kv.Value) && removed.All(k => !config.ContainsKey(k));

    // The topic as this broker knows it once every partition is assigned and those it is a replica of are local; null
    // before.
    private TopicMetadata? Arrived(string topicName)
    {
        if (clusterState.GetTopic(topicName) is not { } known)
            return null;

        var local = logManager.GetTopicMetadata(topicName);
        for (var p = 0; p < known.PartitionCount; p++)
        {
            // Read under the lock the assignment is written under: a partition is created before its replicas are
            // filled in, and one without replicas yet is not assigned.
            var replicas = clusterState.ReplicasOf(new TopicPartition { Topic = topicName, Partition = p });
            if (replicas.Count == 0)
                return null;
            if (replicas.Contains(brokerId) && (local is null || local.PartitionCount <= p))
                return null;
        }
        return local ?? known;
    }
}
