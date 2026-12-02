using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    /// <summary>
    /// Adds partitions to a topic of the cluster (#321): directly when this broker is the controller, through the
    /// controller from any other broker, as a topic is created.
    /// </summary>
    /// <remarks>
    /// CreatePartitions used to add the partitions to the log manager of the broker that was asked, and to nothing
    /// else: no other broker learned of them, and they had no replicas, no leader and no in-sync set. They are now
    /// one entry of the metadata log, which carries the topic's new partition count and the replicas of every new
    /// partition, so the count and the assignments arrive together or not at all.
    /// </remarks>
    public async Task<bool> AddPartitionsAsync(
        string topic, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
    {
        while (true)
        {
            var asked = FollowedLeadership();
            TopicCreationAnswer answer;
            if (_isController)
            {
                answer = await _topicCreation.RunAsync(() => AddPartitionsInTurnAsync(topic, totalPartitions, replicaAssignment, ct))
                    ? TopicCreationAnswer.Created
                    : TopicCreationAnswer.NotCreated;
            }
            else if (_topicCreationRequester is null)
            {
                LogNotController("CreatePartitions");
                return false;
            }
            else
            {
                answer = await _topicCreationRequester.RequestCreatePartitionsAsync(topic, totalPartitions, replicaAssignment, ct);
            }

            if (answer == TopicCreationAnswer.Created)
                return true;
            if (answer != TopicCreationAnswer.NotController && FollowedLeadership() == asked)
                return false;

            LogTopicCreationAsksNextController(topic);
            if (!await NextLeaderAsync(asked, ct))
                return false;
        }
    }

    private async Task<bool> AddPartitionsInTurnAsync(
        string topic, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct)
    {
        if (_clusterState.GetTopic(topic) is not { } known)
        {
            LogPartitionsNotAdded(topic, "the topic is not in the metadata log");
            return false;
        }

        // Asked for by two brokers at once, or asked again after an answer that was lost: the second finds them there.
        if (totalPartitions <= known.PartitionCount)
            return true;

        // The replication factor of partition 0, as Kafka's controller takes it (KAFKA-21252): the topic's own may
        // be the one it was created with, which a reassignment has changed since.
        var replicationFactor = (short)_clusterState.ReplicasOf(new TopicPartition { Topic = topic, Partition = 0 }).Count;
        if (replicationFactor < 1)
        {
            LogPartitionsNotAdded(topic, "partition 0 has no replicas to take the replication factor from");
            return false;
        }

        var brokerIds = UnfencedBrokers();
        if (replicationFactor > _clusterState.Brokers.Count)
        {
            LogReplicationFactorExceedsBrokers(topic, replicationFactor, _clusterState.Brokers.Count);
            return false;
        }

        // Placed on the unfenced brokers first (#326); with none of them there is nobody to lead the new partitions.
        if (replicaAssignment is null && brokerIds.Count == 0)
        {
            LogNoBrokersAvailable(topic);
            return false;
        }

        var added = totalPartitions - known.PartitionCount;
        if (replicaAssignment is not null
            && (replicaAssignment.Count != added || replicaAssignment.Any(replicas => replicas.Count != replicationFactor)))
        {
            LogPartitionsNotAdded(topic, "the replica assignment does not name the new partitions with the topic's replication factor");
            return false;
        }

        var assignments = Enumerable.Range(0, added)
            .Select(i =>
            {
                var partition = known.PartitionCount + i;
                List<int> replicas = replicaAssignment is not null
                    ? [.. replicaAssignment[i]]
                    : PlaceReplicas(brokerIds, partition, replicationFactor);
                return new PartitionAssignment(
                    partition, replicas, _config.MinInSyncReplicas, InitialIsr(replicas), FirstLeader(replicas));
            })
            .ToList();

        var command = new PartitionsAddedCommand(topic, totalPartitions, assignments);
        var data = JsonSerializer.SerializeToUtf8Bytes(command, ClusteringJsonContext.Default.PartitionsAddedCommand);
        var index = await ProposeAsync(MetadataCommandType.PartitionsAdded, data, ct);
        if (index < 0)
        {
            LogNotController("CreatePartitions (Raft propose failed)");
            return false;
        }

        if (!await _raftNode!.WaitForCommitOfAsync(index, data, TimeSpan.FromSeconds(10), ct))
        {
            LogRaftCommitTimeout("PartitionsAdded", index);
            return false;
        }

        await TakePartInAsync(topic, known.TopicId, [.. assignments.Select(a => (a.Partition, a.Replicas))], ct);
        LogPartitionsAdded(topic, known.PartitionCount, totalPartitions);
        return true;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Topic} grew from {From} to {To} partitions")]
    private partial void LogPartitionsAdded(string topic, int from, int to);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No partitions are added to topic {Topic}: {Reason}")]
    private partial void LogPartitionsNotAdded(string topic, string reason);
}
