using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Where a broker in a cluster creates its topics (#214): through the controller into the metadata log, which every
/// broker reads and replays at its start. <see cref="LogManager.CreateTopicAsync"/> hands every creation to it once it
/// is set, whatever the entry point — Kafka, gRPC, the native protocol, GraphQL or an internal topic.
/// </summary>
public interface ITopicCreator
{
    /// <summary>
    /// Creates the topic and completes once this broker knows it, with the topic as this broker knows it.
    /// </summary>
    /// <param name="topicName">The name of the topic.</param>
    /// <param name="partitionCount">The number of partitions.</param>
    /// <param name="replicationFactor">The number of replicas of each partition.</param>
    /// <param name="config">The configuration of the topic, by key.</param>
    /// <param name="replicaAssignment">
    /// The replicas of each partition, by partition index, the preferred leader first, as a client chose them (#202);
    /// <see langword="null"/> to have the controller place them. When given, it has
    /// <paramref name="partitionCount"/> entries of <paramref name="replicationFactor"/> distinct broker ids each.
    /// </param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <exception cref="TopicExistsException">The topic exists already.</exception>
    /// <exception cref="TopicNotCreatedException">No controller took the topic now; asking again may.</exception>
    /// <exception cref="InvalidReplicaAssignmentException">The assignment names a broker the cluster does not have.</exception>
    Task<TopicMetadata> CreateTopicAsync(
        string topicName,
        int partitionCount,
        short replicationFactor,
        Dictionary<string, string>? config,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment,
        CancellationToken cancellationToken);

    /// <summary>
    /// Refuses a topic as <see cref="CreateTopicAsync"/> would, and creates none (#246): for a client that asks for
    /// the checks alone. What only the controller can say, that it took the topic, is not asked.
    /// </summary>
    /// <exception cref="TopicExistsException">The topic exists already.</exception>
    /// <exception cref="InvalidReplicationFactorException">The cluster has fewer brokers than the replication factor.</exception>
    /// <exception cref="InvalidReplicaAssignmentException">The assignment names a broker the cluster does not have, or a partition on fenced brokers alone.</exception>
    Task ValidateNewTopicAsync(
        string topicName,
        short replicationFactor,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment,
        CancellationToken cancellationToken);

    /// <summary>Refuses more partitions as <see cref="AddPartitionsAsync"/> would, and adds none (#246).</summary>
    Task ValidateNewPartitionsAsync(
        string topicName,
        int totalPartitions,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment,
        CancellationToken cancellationToken);

    /// <summary>
    /// Gives the topic more partitions, up to <paramref name="totalPartitions"/>, and completes once this broker
    /// knows them (#321). The new partitions have the replication factor of the topic's partition 0.
    /// </summary>
    /// <param name="topicName">The name of the topic.</param>
    /// <param name="totalPartitions">The number of partitions the topic has afterwards.</param>
    /// <param name="replicaAssignment">
    /// The replicas of each new partition, the preferred leader first, as a client chose them;
    /// <see langword="null"/> to have the controller place them.
    /// </param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <exception cref="InvalidPartitionsException">The topic is unknown, or has that many partitions already.</exception>
    /// <exception cref="InvalidReplicationFactorException">The cluster has fewer brokers than the topic's replication factor.</exception>
    /// <exception cref="InvalidReplicaAssignmentException">The assignment does not fit the new partitions, or names a broker the cluster does not have.</exception>
    /// <exception cref="TopicNotCreatedException">No controller took the change now; asking again may.</exception>
    Task AddPartitionsAsync(
        string topicName,
        int totalPartitions,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment,
        CancellationToken cancellationToken);

    /// <summary>
    /// Deletes the topic from the cluster and completes once it is gone from this broker, its data included. The other
    /// brokers let it go as they learn of it.
    /// </summary>
    /// <exception cref="UnknownTopicException">The topic does not exist.</exception>
    /// <exception cref="TopicNotDeletedException">No controller took the deletion now; asking again may.</exception>
    Task DeleteTopicAsync(string topicName, CancellationToken cancellationToken);

    /// <summary>
    /// The topic as the cluster knows it, null when it does not: a broker that hosts no replica of a topic has no
    /// metadata of its own for it.
    /// </summary>
    TopicMetadata? KnownTopic(string topicName);

    /// <summary>The topics of the cluster, and any this broker alone has.</summary>
    IReadOnlyCollection<TopicMetadata> KnownTopics();

    /// <summary>The topic with this id as the cluster knows it, null when it does not.</summary>
    TopicMetadata? KnownTopic(Guid topicId);
}

/// <summary>
/// More partitions were asked for than a topic can be given: the topic is unknown, or the count asked for is not
/// above the one it has (#321). The message is Kafka's.
/// </summary>
public sealed class InvalidPartitionsException(string message) : Exception(message);

/// <summary>
/// Where a broker in a cluster changes its topics' configs (#119): through the controller into the metadata log, from
/// which every broker hosting the topic's replicas applies it. <see cref="LogManager.UpdateTopicConfigAsync"/> hands
/// every change to it once it is set.
/// </summary>
public interface ITopicConfigWriter
{
    /// <summary>
    /// Sets and removes configs of the topic and completes once this broker has the change. False when the topic is
    /// unknown.
    /// </summary>
    /// <exception cref="TopicConfigNotChangedException">No controller took the change now; asking again may.</exception>
    Task<bool> ChangeTopicConfigAsync(
        string topicName, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed, CancellationToken cancellationToken);
}

/// <summary>No controller took the config change now — it was changing hands or not reachable; asking again may.</summary>
public sealed class TopicConfigNotChangedException(string topicName)
    : Exception($"The controller did not change the config of topic '{topicName}' now; retry")
{
    /// <summary>The topic whose config was not changed.</summary>
    public string TopicName { get; } = topicName;
}

/// <summary>
/// A topic was asked for with more replicas than the cluster has brokers (#315). The message is Kafka's, but for
/// "registered": the brokers counted are those the cluster knows.
/// </summary>
/// <remarks>
/// The controller used to place as many replicas as there were brokers and say nothing: a topic asked for with three
/// replicas while two brokers were known had two, for good.
/// </remarks>
public sealed class InvalidReplicationFactorException : Exception
{
    /// <summary>Creates the exception for a replication factor that the given number of brokers cannot meet.</summary>
    public InvalidReplicationFactorException(short replicationFactor, int brokers)
        : this(replicationFactor, brokers, $"{replicationFactor} cannot be reached because only {brokers} broker(s) are in the cluster.")
    {
    }

    private InvalidReplicationFactorException(short replicationFactor, int brokers, string why)
        : base($"Unable to replicate the partition {replicationFactor} time(s): the target replication factor of {why}")
    {
        ReplicationFactor = replicationFactor;
        Brokers = brokers;
    }

    /// <summary>No broker of the cluster can lead a partition now (#336): each has just registered, or lost its session.</summary>
    public static InvalidReplicationFactorException ForFencedBrokers(short replicationFactor, int brokers)
        => new(replicationFactor, brokers, $"{replicationFactor} cannot be reached now. All brokers are currently fenced.");

    /// <summary>The replication factor asked for.</summary>
    public short ReplicationFactor { get; }

    /// <summary>The brokers the cluster knows.</summary>
    public int Brokers { get; }
}

/// <summary>
/// A topic was to be created under a name that is taken (#300). An <see cref="InvalidOperationException"/>, as which it
/// was thrown before it had a type of its own.
/// </summary>
public sealed class TopicExistsException(string topicName) : InvalidOperationException($"Topic '{topicName}' already exists")
{
    /// <summary>The name asked for.</summary>
    public string TopicName { get; } = topicName;
}

/// <summary>A topic was to be deleted that is not there (#300).</summary>
public sealed class UnknownTopicException(string topicName) : InvalidOperationException($"Topic '{topicName}' does not exist")
{
    /// <summary>The name asked for.</summary>
    public string TopicName { get; } = topicName;
}

/// <summary>No controller took the topic now — it was changing hands or not reachable; asking again may.</summary>
public sealed class TopicNotCreatedException(string topicName)
    : Exception($"The controller did not create topic '{topicName}' now; retry")
{
    /// <summary>The topic that was not created.</summary>
    public string TopicName { get; } = topicName;
}

/// <summary>
/// A client's replica assignment names a broker the cluster does not have (#202). The message is Kafka's.
/// </summary>
public sealed class InvalidReplicaAssignmentException(string message) : Exception(message)
{
    /// <summary>
    /// The first broker of <paramref name="replicaAssignment"/>, in ascending order per partition as Kafka checks
    /// them, that <paramref name="isRegistered"/> does not know; null when it knows them all.
    /// </summary>
    public static InvalidReplicaAssignmentException? ForUnknownBroker(
        IReadOnlyList<IReadOnlyList<int>> replicaAssignment, Func<int, bool> isRegistered)
    {
        foreach (var replicas in replicaAssignment)
        {
            foreach (var brokerId in replicas.Order())
            {
                if (!isRegistered(brokerId))
                    return new InvalidReplicaAssignmentException(
                        $"The manual partition assignment includes broker {brokerId}, but no such broker is registered.");
            }
        }
        return null;
    }

    /// <summary>
    /// The first partition of <paramref name="replicaAssignment"/> whose replicas are all fenced (#334): none of
    /// them can lead it. The message is Kafka's.
    /// </summary>
    /// <param name="replicaAssignment">The replicas of each partition, as the client chose them.</param>
    /// <param name="firstPartition">The partition the first entry is for.</param>
    /// <param name="isFenced">Whether a broker is fenced.</param>
    public static InvalidReplicaAssignmentException? ForFencedBrokers(
        IReadOnlyList<IReadOnlyList<int>> replicaAssignment, int firstPartition, Func<int, bool> isFenced)
    {
        for (var i = 0; i < replicaAssignment.Count; i++)
        {
            if (replicaAssignment[i].Count > 0 && replicaAssignment[i].All(isFenced))
                return new InvalidReplicaAssignmentException(
                    $"All brokers specified in the manual partition assignment for partition {firstPartition + i} are fenced or in controlled shutdown.");
        }
        return null;
    }
}

/// <summary>
/// The controller did not delete the topic: it was changing hands or not reachable. The topic is there still, and
/// asking again may delete it.
/// </summary>
public sealed class TopicNotDeletedException(string topicName)
    : Exception($"The controller did not delete the topic '{topicName}'; retry");
