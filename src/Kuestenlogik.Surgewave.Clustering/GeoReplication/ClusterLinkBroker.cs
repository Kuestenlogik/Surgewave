using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// What the cluster links of a broker need to know of it and of its cluster. Left as it is, it is a broker on its own.
/// </summary>
/// <remarks>
/// Every broker of a cluster runs every link: it fetches the partitions it leads and takes over the offsets of the
/// groups it coordinates. What is done once for the cluster, creating the topics say, its controller does.
/// </remarks>
public sealed class ClusterLinkBroker
{
    /// <summary>Whether this broker is the controller.</summary>
    public Func<bool> IsController { get; init; } = static () => true;

    /// <summary>Who leads the partitions.</summary>
    public IPartitionLeadership? Leadership { get; init; }

    /// <summary>The offsets of the partitions other brokers lead.</summary>
    public IPartitionViews? Partitions { get; init; }

    /// <summary>The consumer groups; without them no offsets are synchronized.</summary>
    public IConsumerGroupCoordinator? Groups { get; init; }

    /// <summary>Which broker coordinates a group.</summary>
    public ICoordinatorLocator? Coordinators { get; init; }

    /// <summary>The access rules; without them none are taken over.</summary>
    public IClusterLinkAcls? Acls { get; init; }

    /// <summary>The replicas a mirror topic is created with.</summary>
    public Func<short> ReplicationFactor { get; init; } = static () => 1;

    internal bool IsLedHere(TopicPartition partition) => Leadership?.IsNotLedHere(partition) != true;

    internal bool Coordinates(string group) => Coordinators?.IsLocal(CoordinatorKind.Group, group) != false;

    /// <summary>
    /// Where each partition of the topics ends, at its leader. One whose leader does not tell is left out.
    /// </summary>
    internal async Task<IReadOnlyDictionary<TopicPartition, long>> EndsAsync(
        LogManager logManager, IReadOnlyCollection<TopicMetadata> topics, CancellationToken cancellationToken)
    {
        var ends = new Dictionary<TopicPartition, long>();
        var elsewhere = false;
        foreach (var topic in topics)
        {
            for (var i = 0; i < topic.PartitionCount; i++)
            {
                var partition = new TopicPartition { Topic = topic.Name, Partition = i };
                if (IsLedHere(partition))
                    ends[partition] = logManager.GetLog(partition)?.HighWatermark ?? 0;
                else
                    elsewhere = true;
            }
        }

        if (elsewhere && Partitions is not null)
        {
            foreach (var (partition, offsets) in await Partitions.OffsetsOfOtherLeadersAsync(topics, cancellationToken).ConfigureAwait(false))
                ends.TryAdd(partition, offsets.HighWatermark);
        }
        return ends;
    }
}

/// <summary>Where a cluster link writes the access rules of the remote cluster to.</summary>
public interface IClusterLinkAcls
{
    /// <summary>Adds the rule; false where there is such a rule already.</summary>
    bool Add(RemoteAcl acl);

    /// <summary>Removes the rule.</summary>
    void Remove(RemoteAcl acl);
}
