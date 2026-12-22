using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// How the transactions of a partition ended, for a reader that hands out committed records alone (#335).
/// </summary>
public interface ITransactionOutcomes
{
    /// <summary>
    /// The offset of the first record whose transaction is open still, <paramref name="highWatermark"/> where none is.
    /// </summary>
    long GetLastStableOffset(TopicPartition partition, long highWatermark);

    /// <summary>Whether the producer's batch at <paramref name="batchBaseOffset"/> belongs to an aborted transaction.</summary>
    bool IsBatchAborted(TopicPartition partition, long producerId, long batchBaseOffset);

    /// <summary>Completes at the next end of a transaction. Take it before asking, then await it.</summary>
    Task Ended { get; }
}
