using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Where the partitions of a cluster are led, for a broker's own records (#233): those of its audit, telemetry, change
/// data capture and dead letter topics go to the leader of their partition, as a producer's do.
/// </summary>
public interface IPartitionLeaders
{
    /// <summary>The id of this broker.</summary>
    int LocalBrokerId { get; }

    /// <summary>Whether this broker knows that it does not lead <paramref name="partition"/>.</summary>
    bool IsNotLedHere(TopicPartition partition);

    /// <summary>
    /// Hands a record batch to the broker that leads the partition: the offset it was appended at, null when it was
    /// not.
    /// </summary>
    Task<long?> AppendAtLeaderAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken);
}

/// <summary>
/// No leader took the records: the partition has none, or it could not be reached, or it changed meanwhile. Asking
/// again may be answered otherwise.
/// </summary>
public sealed class NotAppendedAtLeaderException(TopicPartition partition)
    : Exception($"The leader of {partition.Topic}-{partition.Partition} did not take the records");
