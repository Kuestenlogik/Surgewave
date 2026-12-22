using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Broker.ShareGroups;

/// <summary>
/// Appends dead letters to the partitions this broker leads (#193), as a produce with <c>acks=all</c>: answered once
/// every in-sync replica has them. Without a leadership and a commit gate — a broker on its own — every partition is
/// this broker's and an append is all there is to wait for.
/// </summary>
public sealed class LocalDeadLetterAppender(
    LogManager logManager, IPartitionLeadership? leadership = null, IPartitionCommitGate? commitGate = null) : IDeadLetterAppender
{
    private static readonly TimeSpan CommitTimeout = TimeSpan.FromSeconds(30);

    /// <inheritdoc />
    public async Task<ClusterRpcStatus> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
    {
        // Another broker sent this batch: only a topic that takes dead letters gets it, whoever asks.
        if (!DeadLetterQueue.TakesDeadLetters(logManager.KnownTopic(partition.Topic)))
            return ClusterRpcStatus.UnknownTopicOrPartition;
        if (leadership?.IsNotLedHere(partition) == true || logManager.GetLog(partition) is null)
            return ClusterRpcStatus.NotLeaderForPartition;
        if (commitGate?.CanAdmitDurableWrite(partition) == false)
            return ClusterRpcStatus.NotEnoughReplicas;

        if (recordBatch.Length <= KafkaConstants.RecordBatch.HeaderSize)
            return ClusterRpcStatus.Unknown;
        var count = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Span[KafkaConstants.RecordBatch.LastOffsetDeltaOffset..]) + 1;
        var baseOffset = await logManager.AppendBatchAsync(partition, recordBatch, cancellationToken).ConfigureAwait(false);
        return commitGate is null
            || await commitGate.WaitForDurableCommitAsync(partition, baseOffset + count, CommitTimeout, cancellationToken).ConfigureAwait(false)
            ? ClusterRpcStatus.None
            : ClusterRpcStatus.NotEnoughReplicas;
    }
}
