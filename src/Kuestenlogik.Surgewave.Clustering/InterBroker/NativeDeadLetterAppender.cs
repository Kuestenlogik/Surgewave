using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Protocol.Native;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// Hands undeliverable records of a share group to the broker that leads the dead letter topic's partition, over the
/// inter-broker channel (#193).
/// </summary>
public sealed partial class NativeDeadLetterAppender(
    ConnectionPool connectionPool, ClusterState clusterState, int localBrokerId, ILogger<NativeDeadLetterAppender> logger) : IDeadLetterAppender
{
    // Longer than the leader waits for its replicas.
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(35);

    /// <inheritdoc />
    public async Task<ClusterRpcStatus> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
    {
        if (clusterState.GetPartitionState(partition) is not { } state
            || state.LeaderBrokerId == localBrokerId
            || clusterState.GetBroker(state.LeaderBrokerId) is not { } broker)
            return ClusterRpcStatus.NotLeaderForPartition;

        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(RequestTimeout);
            var token = timeoutCts.Token;

            var frame = InterBrokerFrameCodec.EncodeFrame(
                SurgewaveOpCode.InterBrokerDeadLetters, new DeadLettersPayload(partition.Topic, partition.Partition, recordBatch));
            var connection = await connectionPool.GetConnectionAsync(broker.Host, broker.ReplicationPort, token).ConfigureAwait(false);
            var exchangeComplete = false;
            try
            {
                await connection.Stream.WriteAsync(frame, token).ConfigureAwait(false);
                await connection.Stream.FlushAsync(token).ConfigureAwait(false);
                var response = await InterBrokerFrameCodec.ReadFrameAsync(connection.Stream, token).ConfigureAwait(false)
                    ?? throw new EndOfStreamException("Connection closed while reading the answer to dead letters");
                exchangeComplete = true;

                var reader = new SurgewavePayloadReader(response.Payload.Span);
                return InterBrokerStatusPayload.Read(ref reader).Status;
            }
            finally
            {
                if (exchangeComplete) connection.Return(); else connection.Discard();
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            LogSendFailed(partition.Topic, partition.Partition, state.LeaderBrokerId, ex);
            return ClusterRpcStatus.Unknown;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not hand dead letters for {Topic}-{Partition} to broker {BrokerId}")]
    private partial void LogSendFailed(string topic, int partition, int brokerId, Exception ex);
}
