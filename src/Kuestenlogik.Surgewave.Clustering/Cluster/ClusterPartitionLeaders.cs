using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>The leaders of the cluster's partitions, reached over the inter-broker channel (#233).</summary>
public sealed class ClusterPartitionLeaders(int localBrokerId, IPartitionLeadership leadership, NativeRecordForwarder forwarder)
    : IPartitionLeaders
{
    /// <inheritdoc />
    public int LocalBrokerId => localBrokerId;

    /// <inheritdoc />
    public bool IsNotLedHere(TopicPartition partition) => leadership.IsNotLedHere(partition);

    /// <inheritdoc />
    public Task<long?> AppendAtLeaderAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
        => forwarder.AppendAsync(partition, recordBatch, cancellationToken);
}
