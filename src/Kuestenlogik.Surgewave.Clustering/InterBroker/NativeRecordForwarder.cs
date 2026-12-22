using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Protocol.Native;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// Hands what a client of a payload protocol published to the leader of its partition, over the inter-broker channel
/// (#335): such a client knows no leaders, and cannot ask another broker.
/// </summary>
public sealed partial class NativeRecordForwarder(
    ConnectionPool connectionPool, ClusterState clusterState, int localBrokerId, ILogger<NativeRecordForwarder> logger)
{
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The offset the partition's leader appended the batch at; null when it did not, or did not say. A leader that is
    /// lost before it answers may have appended it.
    /// </summary>
    public async Task<long?> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
    {
        if (clusterState.GetPartitionState(partition) is not { } state
            || state.LeaderBrokerId == localBrokerId
            || clusterState.GetBroker(state.LeaderBrokerId) is not { } broker)
            return null;

        try
        {
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            bounded.CancelAfter(RequestTimeout);
            var frame = InterBrokerFrameCodec.EncodeFrame(
                SurgewaveOpCode.InterBrokerForwardRecords, new ForwardRecordsPayload(partition.Topic, partition.Partition, recordBatch));
            var connection = await connectionPool.GetConnectionAsync(broker.Host, broker.ReplicationPort, bounded.Token).ConfigureAwait(false);
            var exchangeComplete = false;
            try
            {
                await connection.Stream.WriteAsync(frame, bounded.Token).ConfigureAwait(false);
                await connection.Stream.FlushAsync(bounded.Token).ConfigureAwait(false);
                var response = await InterBrokerFrameCodec.ReadFrameAsync(connection.Stream, bounded.Token).ConfigureAwait(false)
                    ?? throw new EndOfStreamException("Connection closed while reading the answer to forwarded records");
                exchangeComplete = true;

                // A broker of an earlier release does not know the request, and one that failed at it answers an error.
                if (response.Opcode != SurgewaveOpCode.InterBrokerForwardRecords)
                {
                    LogRefused(partition.Topic, partition.Partition, state.LeaderBrokerId, ClusterRpcStatus.Unknown);
                    return null;
                }

                var reader = new SurgewavePayloadReader(response.Payload.Span);
                var answer = ForwardRecordsResponsePayload.Read(ref reader);
                if (answer.Status == ClusterRpcStatus.None)
                    return answer.BaseOffset;
                LogRefused(partition.Topic, partition.Partition, state.LeaderBrokerId, answer.Status);
                return null;
            }
            finally
            {
                if (exchangeComplete) connection.Return(); else connection.Discard();
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            LogNotAnswered(partition.Topic, partition.Partition, state.LeaderBrokerId, ex);
            return null;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Broker {BrokerId} did not take a record for {Topic}-{Partition}: {Status}")]
    private partial void LogRefused(string topic, int partition, int brokerId, ClusterRpcStatus status);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not hand a record for {Topic}-{Partition} to broker {BrokerId}")]
    private partial void LogNotAnswered(string topic, int partition, int brokerId, Exception ex);
}
