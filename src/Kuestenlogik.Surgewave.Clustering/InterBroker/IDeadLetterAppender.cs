using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// Appends a share group's undeliverable records to a partition of its dead letter topic (KIP-1191, #193): on this
/// broker when it leads the partition, on the broker that does over the inter-broker channel otherwise.
/// </summary>
public interface IDeadLetterAppender
{
    /// <summary>
    /// Appends the record batch, answered once every in-sync replica of the partition has it.
    /// <see cref="ClusterRpcStatus.NotLeaderForPartition"/> when the broker asked does not lead the partition.
    /// </summary>
    Task<ClusterRpcStatus> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken);
}
