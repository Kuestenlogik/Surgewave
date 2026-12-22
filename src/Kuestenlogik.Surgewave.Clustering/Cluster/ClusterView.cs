using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// What a broker knows of its cluster, for the answers that describe it: the controller, the brokers, and who leads
/// and replicates a partition (#272).
/// </summary>
/// <remarks>
/// The native cluster and topic answers and the gRPC metadata were written for a single broker and named the broker
/// asked as the controller, the only node and the only replica of every partition, in a cluster of three as well.
/// They answer from this, as the Kafka Metadata path answers from the cluster state. A broker that runs alone has no
/// view, and answers as before.
/// </remarks>
public sealed class ClusterView : IPartitionViews
{
    private readonly ClusterState _state;
    private readonly Func<int, bool> _isAlive;
    private readonly Func<int> _raftTerm;
    private readonly NativeLeaderOffsets? _leaderOffsets;
    private readonly Func<int, bool> _isFenced;

    /// <param name="state">The cluster state the metadata log is applied to.</param>
    /// <param name="localBrokerId">This broker.</param>
    /// <param name="isAlive">Whether this broker holds a broker to be alive: its failure detector.</param>
    /// <param name="raftTerm">The term this broker's Raft node is in.</param>
    /// <param name="leaderOffsets">How the other brokers are asked for the offsets of the partitions they lead (#299).</param>
    /// <param name="isFenced">Whether the metadata log has a broker fenced (#336).</param>
    public ClusterView(
        ClusterState state, int localBrokerId, Func<int, bool> isAlive, Func<int> raftTerm, NativeLeaderOffsets? leaderOffsets = null,
        Func<int, bool>? isFenced = null)
    {
        _isFenced = isFenced ?? (_ => false);
        _leaderOffsets = leaderOffsets;
        _state = state;
        LocalBrokerId = localBrokerId;
        _isAlive = isAlive;
        _raftTerm = raftTerm;
    }

    /// <summary>This broker.</summary>
    public int LocalBrokerId { get; }

    /// <summary>The broker with this id, <c>null</c> where the cluster has none.</summary>
    public BrokerNode? Broker(int brokerId) => _state.GetBroker(brokerId);

    /// <summary>The controller this broker knows, -1 while it knows none.</summary>
    public int ControllerId => _state.ControllerId;

    /// <summary>Whether this broker is the controller.</summary>
    public bool IsController => ControllerId == LocalBrokerId;

    /// <summary>The controller's epoch.</summary>
    public int ControllerEpoch => _state.ControllerEpoch;

    /// <summary>The term this broker's Raft node is in.</summary>
    public int RaftTerm => _raftTerm();

    /// <summary>The topics of the cluster, not only those this broker holds a replica of.</summary>
    public IReadOnlyCollection<TopicMetadata> Topics => [.. _state.Topics.Values];

    /// <summary>The brokers of the cluster, by id.</summary>
    public IReadOnlyList<BrokerView> Brokers =>
        [.. _state.Brokers.Values
            .OrderBy(b => b.BrokerId)
            .Select(b => new BrokerView(b, IsController: b.BrokerId == ControllerId, IsAlive: _isAlive(b.BrokerId), IsFenced: _isFenced(b.BrokerId)))];

    /// <summary>The topic as the cluster knows it, null when it does not.</summary>
    public TopicMetadata? Topic(string name) => _state.GetTopic(name);

    /// <summary>
    /// Who leads and replicates the partition, null when the cluster state does not know it. The leader is -1 for a
    /// partition without one.
    /// </summary>
    public PartitionView? Partition(TopicPartition partition)
    {
        var state = _state.GetPartitionState(partition);
        return state is null
            ? null
            : new PartitionView(state.LeaderBrokerId, state.LeaderEpoch, [.. state.Replicas], _state.GetIsrSnapshot(partition));
    }

    /// <inheritdoc />
    public Task<IReadOnlyDictionary<TopicPartition, PartitionOffsets>> OffsetsOfOtherLeadersAsync(
        IReadOnlyCollection<TopicMetadata> topics, CancellationToken cancellationToken)
        => _leaderOffsets?.AskAsync(
                topics.SelectMany(t => Enumerable.Range(0, t.PartitionCount).Select(p => new TopicPartition { Topic = t.Name, Partition = p })),
                cancellationToken)
            ?? Task.FromResult<IReadOnlyDictionary<TopicPartition, PartitionOffsets>>(new Dictionary<TopicPartition, PartitionOffsets>());
}

/// <summary>A broker of the cluster as another broker sees it.</summary>
/// <param name="Broker">The broker.</param>
/// <param name="IsController">Whether it is the controller.</param>
/// <param name="IsAlive">Whether the asked broker's failure detector hears it.</param>
/// <param name="IsFenced">Whether the metadata log has it fenced: it leads nothing, and clients are not sent to it (#336).</param>
public readonly record struct BrokerView(BrokerNode Broker, bool IsController, bool IsAlive, bool IsFenced);
