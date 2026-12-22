using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Sending half of a controlled shutdown (#180): a departing broker asking the controller to take
/// its partition leaderships away.
/// </summary>
/// <remarks>
/// The counterpart of <see cref="IControlledShutdownCoordinator"/>, kept as its own interface so
/// the controller does not depend on a transport and the shutdown path can be exercised without
/// one.
/// </remarks>
public interface IControlledShutdownRequester
{
    /// <summary>
    /// Asks the controller to move every partition <paramref name="brokerId"/> leads. Returns the
    /// partitions it still leads afterwards — empty when all of them moved — or
    /// <see langword="null"/> when the controller could not be reached or refused, in which case
    /// the caller has nothing better than the heartbeat timeout to fall back on.
    /// </summary>
    Task<IReadOnlyList<TopicPartition>?> RequestControlledShutdownAsync(
        int brokerId, long brokerEpoch, CancellationToken ct = default);
}

/// <summary>
/// How a broker that is not the controller has a group config changed (#228): it asks the controller, which writes the
/// change to the metadata log.
/// </summary>
public interface IGroupConfigRequester
{
    /// <summary>
    /// Asks the controller to set one config of a group, or remove it with a null value (#228). True once the
    /// controller committed it; false when it refused or could not be reached — the client retries.
    /// </summary>
    Task<bool> RequestSetGroupConfigAsync(string groupId, string name, string? value, CancellationToken ct = default);
}

/// <summary>
/// How a broker that is not the controller has a topic's config changed (#119): it asks the controller, which writes the
/// change to the metadata log.
/// </summary>
public interface ITopicConfigRequester
{
    /// <summary>
    /// Asks the controller to set and remove configs of a topic. True once the controller committed it; false when it
    /// refused or could not be reached — the client retries.
    /// </summary>
    Task<bool> RequestChangeTopicConfigAsync(
        string topic, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed, CancellationToken ct = default);
}

/// <summary>
/// How a broker that is not the controller has a partition's leader elected (#297): it asks the controller, the only
/// broker that elects.
/// </summary>
public interface ILeaderElectionRequester
{
    /// <summary>
    /// Asks the controller for the election, and says what it answered: <see cref="ClusterRpcStatus.NotController"/>
    /// where none is known, <see cref="ClusterRpcStatus.Unknown"/> where it could not be reached.
    /// </summary>
    Task<ClusterRpcStatus> RequestElectLeaderAsync(TopicPartition tp, bool unclean, CancellationToken ct = default);
}

/// <summary>
/// How a broker that is not the controller has a topic created (#207): it asks the controller, which writes the topic
/// to the metadata log. A broker never creates a cluster topic for itself alone.
/// </summary>
public interface ITopicCreationRequester
{
    /// <summary>
    /// Asks the controller to create the topic, and says what it answered. A replica assignment the client chose
    /// travels with it (#202); null has the controller place the replicas.
    /// </summary>
    Task<TopicCreationAnswer> RequestCreateTopicAsync(
        string topic, int partitions, short replicationFactor, IReadOnlyDictionary<string, string>? config,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct = default);

    /// <summary>
    /// Asks the controller to give the topic more partitions (#321), and says what it answered.
    /// </summary>
    Task<TopicCreationAnswer> RequestCreatePartitionsAsync(
        string topic, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken ct = default);

    /// <summary>
    /// Asks the controller to delete the topic with this id, and says what it answered:
    /// <see cref="TopicCreationAnswer.Created"/> where the deletion is in the metadata log.
    /// </summary>
    Task<TopicCreationAnswer> RequestDeleteTopicAsync(string topic, Guid topicId, CancellationToken ct = default);
}

/// <summary>What the broker asked for a topic as the controller answered (#268).</summary>
public enum TopicCreationAnswer
{
    /// <summary>The controller wrote the change to the metadata log.</summary>
    Created,

    /// <summary>
    /// The broker asked does not hold the office: it lost it since this broker's node last heard of a leader, or this
    /// broker knows no controller yet. The next leader is asked once the node knows it.
    /// </summary>
    NotController,

    /// <summary>
    /// The controller did not make the change, or could not be reached: the client is answered with a retriable
    /// error and asks again.
    /// </summary>
    NotCreated,
}

/// <summary>
/// How a broker that does not lead the metadata log learns the quorum as its leader knows it (#340).
/// </summary>
public interface IQuorumRequester
{
    /// <summary>
    /// Asks the controller, which leads the metadata log, to describe the quorum. Null when no controller is known,
    /// it could not be reached, or it does not lead.
    /// </summary>
    Task<Kuestenlogik.Surgewave.Clustering.Raft.QuorumDescription?> RequestDescribeQuorumAsync(CancellationToken ct = default);

    /// <summary>
    /// Hands a change of the voters to the controller, which leads the metadata log (#341). Null when no controller
    /// is known or it could not be reached; the change may have been made all the same where the answer was lost.
    /// </summary>
    Task<Kuestenlogik.Surgewave.Clustering.Raft.VoterChangeResult?> RequestVoterChangeAsync(
        Kuestenlogik.Surgewave.Clustering.Raft.VoterChange change, CancellationToken ct = default);
}

/// <summary>The quorum of the metadata log as its leader knows it (#340), and the changes of its voters (#341).</summary>
public interface IQuorumDescriber
{
    /// <summary>The quorum as this node knows it, null unless it leads the metadata log.</summary>
    Kuestenlogik.Surgewave.Clustering.Raft.QuorumDescription? DescribeQuorumAsLeader();

    /// <summary>
    /// The quorum as the leader of the metadata log knows it: this node's own answer where it leads, the leader's
    /// otherwise. Null when there is no leader to ask.
    /// </summary>
    Task<Kuestenlogik.Surgewave.Clustering.Raft.QuorumDescription?> DescribeQuorumAsync(CancellationToken ct);

    /// <summary>The voters of the metadata log with their endpoints, where a change has named them (#341).</summary>
    Kuestenlogik.Surgewave.Clustering.Raft.RaftConfiguration? VotersOfLog { get; }

    /// <summary>Makes a change of the voters where this node leads the metadata log (#341).</summary>
    Task<Kuestenlogik.Surgewave.Clustering.Raft.VoterChangeResult> ChangeVoterAsLeaderAsync(
        Kuestenlogik.Surgewave.Clustering.Raft.VoterChange change, CancellationToken ct);

    /// <summary>
    /// Has a change of the voters made by the leader of the metadata log (#341): by this node where it leads, by the
    /// leader it is handed to otherwise.
    /// </summary>
    Task<Kuestenlogik.Surgewave.Clustering.Raft.VoterChangeResult> ChangeVoterAsync(
        Kuestenlogik.Surgewave.Clustering.Raft.VoterChange change, CancellationToken ct);
}
