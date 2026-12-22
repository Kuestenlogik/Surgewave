using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Raft;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    /// <summary>
    /// Deletes a topic of the cluster: directly when this broker is the controller, through the controller from any
    /// other broker, as a topic is created.
    /// </summary>
    /// <remarks>
    /// DeleteTopics used to delete the topic from the log manager of the broker that was asked, and from nothing else:
    /// the other brokers kept their replicas, the metadata log kept the topic, and it was back after a restart. It is
    /// now an entry of the metadata log, and every broker deletes what it holds when it applies it.
    /// </remarks>
    public Task<bool> DeleteTopicAsync(string topic, Guid topicId, CancellationToken ct)
        => ThroughTheControllerAsync(
            "DeleteTopic", topic,
            () => DeleteTopicInTurnAsync(topic, topicId, ct),
            requester => requester.RequestDeleteTopicAsync(topic, topicId, ct),
            ct);

    private async Task<bool> DeleteTopicInTurnAsync(string topic, Guid topicId, CancellationToken ct)
    {
        // Asked for by two brokers at once, or asked again after an answer that was lost: it is gone already, and a
        // topic created since under its name is another one.
        if (_clusterState.GetTopic(topic) is not { } known || known.TopicId != topicId)
            return true;

        var data = JsonSerializer.SerializeToUtf8Bytes(
            new TopicDeletedCommand(topic, topicId), ClusteringJsonContext.Default.TopicDeletedCommand);
        var index = await ProposeAsync(MetadataCommandType.TopicDeleted, data, ct);
        if (index < 0)
        {
            LogNotController("DeleteTopic (Raft propose failed)");
            return false;
        }

        if (await _raftNode!.WaitForCommitOfAsync(index, data, TimeSpan.FromSeconds(10), ct))
            return true;

        LogRaftCommitTimeout("TopicDeleted", index);
        return false;
    }
}
