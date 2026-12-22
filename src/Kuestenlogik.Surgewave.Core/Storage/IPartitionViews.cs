using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The partitions as the cluster knows them, for an answer that describes a topic (#299): a broker's
/// <see cref="LogManager"/> has only its own copies.
/// </summary>
public interface IPartitionViews
{
    /// <summary>
    /// Who leads and replicates the partition, null when the cluster does not know it. The leader is -1 for a partition
    /// without one.
    /// </summary>
    PartitionView? Partition(TopicPartition partition);

    /// <summary>
    /// The offsets of the topics' partitions that other brokers lead, asked of them now. A partition is missing where
    /// its leader did not answer, and where this broker leads it.
    /// </summary>
    Task<IReadOnlyDictionary<TopicPartition, PartitionOffsets>> OffsetsOfOtherLeadersAsync(
        IReadOnlyCollection<TopicMetadata> topics, CancellationToken cancellationToken);
}

/// <summary>A partition's leader, replicas and in-sync replicas.</summary>
public readonly record struct PartitionView(int Leader, int LeaderEpoch, IReadOnlyList<int> Replicas, IReadOnlyList<int> Isr);

/// <summary>Where a partition's log starts, and up to where a consumer may read it.</summary>
public readonly record struct PartitionOffsets(long LogStartOffset, long HighWatermark);
