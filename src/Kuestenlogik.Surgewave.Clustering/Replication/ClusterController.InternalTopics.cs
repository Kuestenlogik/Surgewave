using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    private readonly CoalescedWork _ensuringInternalTopics = new();

    /// <summary>
    /// Creates the coordinators' topics once the cluster can carry them: <c>__consumer_offsets</c> (#204) and
    /// <c>__transaction_state</c> (#197) and <c>__share_group_state</c> (#228). Called when this broker becomes controller and after every broker
    /// registration, so a topic appears as soon as enough brokers are known for its replication factor; concurrent
    /// calls collapse into one more run after the one under way, which may have counted the brokers before the one the
    /// call is about was unfenced (#184). Compacted, as Kafka's.
    /// </summary>
    /// <remarks>
    /// Created up front rather than on the first FindCoordinator as Kafka does: a broker that is not the
    /// controller has no way yet to ask the controller to create a topic, and a FindCoordinator that reached the
    /// controller only by chance would leave groups and transactions waiting on luck.
    /// </remarks>
    private Task EnsureInternalTopicsAsync(CancellationToken ct)
        => _ensuringInternalTopics.RunAsync(() => EnsureInternalTopicsOnceAsync(ct));

    private async Task EnsureInternalTopicsOnceAsync(CancellationToken ct)
    {
        if (!_isController)
            return;

        try
        {
            // Not known yet: the topics may be in the log already. Without a majority there is nothing to create them
            // with either, and the next registration or unfencing asks again.
            if (!await KnowsTheMetadataLogAsync(ct).ConfigureAwait(false))
                return;

            await EnsureInternalTopicAsync(CoordinatorPartitioner.GroupTopic,
                _config.OffsetsTopicNumPartitions, _config.OffsetsTopicReplicationFactor, ct).ConfigureAwait(false);
            await EnsureInternalTopicAsync(CoordinatorPartitioner.TransactionTopic,
                _config.TransactionStateLogNumPartitions, _config.TransactionStateLogReplicationFactor, ct).ConfigureAwait(false);
            await EnsureInternalTopicAsync(CoordinatorPartitioner.ShareStateTopic,
                _config.ShareStateTopicNumPartitions, _config.ShareStateTopicReplicationFactor, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down; the next controller creates it.
        }
    }

    // Creates the topic, or completes one an earlier controller left without partition assignments.
    private async Task EnsureInternalTopicAsync(string topic, int partitions, short configuredReplicationFactor, CancellationToken ct)
    {
        var existing = _clusterState.GetTopic(topic);
        if (existing is not null)
        {
            // A controller that lost its leadership between TopicCreated and the partition assignments left the
            // topic without them; every key mapped to such a partition would have no coordinator.
            var missing = UnassignedPartitions(existing);
            if (missing.Count == 0)
                return;
            LogInternalTopicCompleting(existing.Name, missing.Count);
            if (!await AssignPartitionsViaRaftAsync(existing.Name, existing.TopicId, missing, existing.ReplicationFactor, ct)
                    .ConfigureAwait(false))
                LogInternalTopicNotCreated(existing.Name);
            return;
        }

        var replicationFactor = (short)Math.Min(configuredReplicationFactor, ConfiguredClusterSize());
        // On unfenced brokers only (#326): a coordinator topic is created once, and a replica on a broker that has
        // registered and is not unfenced yet would start outside the ISR. This is run again when a broker is
        // unfenced.
        var placeable = _clusterState.Brokers.Keys.Count(CanHostNewReplicas);
        if (placeable < replicationFactor)
        {
            LogInternalTopicWaitingForBrokers(topic, placeable, replicationFactor);
            return;
        }

        var created = await CreateTopicAsync(
            topic, partitions, replicationFactor,
            new Dictionary<string, string> { ["cleanup.policy"] = "compact" }, replicaAssignment: null, ct).ConfigureAwait(false);
        if (!created)
            LogInternalTopicNotCreated(topic);
    }

    // The partitions of a topic the metadata log has no replica assignment for.
    private List<int> UnassignedPartitions(Core.Models.TopicMetadata topic) =>
        [.. Enumerable.Range(0, topic.PartitionCount).Where(p =>
            _clusterState.GetPartitionState(new Core.Models.TopicPartition { Topic = topic.Name, Partition = p }) is not { Replicas.Count: > 0 })];

    /// <summary>
    /// The brokers this cluster is configured with: this one and every other id in ClusterNodes. A replication
    /// factor above it could never be met, so a broker on its own gets 1.
    /// </summary>
    private int ConfiguredClusterSize()
    {
        var ids = new HashSet<int> { _config.BrokerId };
        foreach (var node in _config.ClusterNodes.Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            var id = node.Trim().Split(':')[0];
            if (int.TryParse(id, out var brokerId))
                ids.Add(brokerId);
        }
        return ids.Count;
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Internal topic {Topic} waits for brokers: {Known} to place a replica on, replication factor {ReplicationFactor}")]
    private partial void LogInternalTopicWaitingForBrokers(string topic, int known, short replicationFactor);

    [LoggerMessage(Level = LogLevel.Information, Message = "Internal topic {Topic} exists without an assignment for {Missing} partition(s); assigning them")]
    private partial void LogInternalTopicCompleting(string topic, int missing);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Internal topic {Topic} could not be created; retried on the next broker registration")]
    private partial void LogInternalTopicNotCreated(string topic);
}
