using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// Asks the leaders of partitions for their offsets, over the inter-broker channel (#299).
/// </summary>
/// <remarks>
/// A broker that described a topic told the offsets of its own copy: 0 where it has none, and a follower's where it has
/// one. A leader that does not answer is left out, and the caller falls back to what it has.
/// </remarks>
public sealed partial class NativeLeaderOffsets(
    ConnectionPool connectionPool, ClusterState clusterState, int localBrokerId, ILogger<NativeLeaderOffsets> logger)
{
    // A description is looked at by a person: one dead leader does not hold it up for longer than this.
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(3);

    /// <summary>The offsets of those of the partitions other brokers lead, as those brokers have them now.</summary>
    public async Task<IReadOnlyDictionary<TopicPartition, PartitionOffsets>> AskAsync(
        IEnumerable<TopicPartition> partitions, CancellationToken cancellationToken)
    {
        // One request to each leader, whatever the number of topics.
        var byLeader = partitions
            .Select(p => (Partition: p, Leader: clusterState.GetPartitionState(p)?.LeaderBrokerId ?? -1))
            .Where(p => p.Leader >= 0 && p.Leader != localBrokerId)
            .GroupBy(p => p.Leader, p => p.Partition);

        var answers = await Task.WhenAll(byLeader.Select(g => AskAsync(g.Key, [.. g], cancellationToken))).ConfigureAwait(false);
        var offsets = new Dictionary<TopicPartition, PartitionOffsets>();
        foreach (var (partition, told) in answers.SelectMany(a => a))
            offsets[partition] = told;
        return offsets;
    }

    private async Task<IReadOnlyList<KeyValuePair<TopicPartition, PartitionOffsets>>> AskAsync(
        int leaderId, List<TopicPartition> partitions, CancellationToken cancellationToken)
    {
        if (clusterState.GetBroker(leaderId) is not { } broker)
            return [];

        try
        {
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            bounded.CancelAfter(RequestTimeout);
            var frame = InterBrokerFrameCodec.EncodeFrame(
                SurgewaveOpCode.InterBrokerLeaderOffsets, new LeaderOffsetsPayload(partitions));
            var connection = await connectionPool.GetConnectionAsync(broker.Host, broker.ReplicationPort, bounded.Token).ConfigureAwait(false);
            var exchangeComplete = false;
            try
            {
                await connection.Stream.WriteAsync(frame, bounded.Token).ConfigureAwait(false);
                await connection.Stream.FlushAsync(bounded.Token).ConfigureAwait(false);
                var response = await InterBrokerFrameCodec.ReadFrameAsync(connection.Stream, bounded.Token).ConfigureAwait(false)
                    ?? throw new EndOfStreamException("Connection closed while reading a leader's offsets");
                exchangeComplete = true;

                // A broker of an earlier release does not know the request.
                if (response.Opcode != SurgewaveOpCode.InterBrokerLeaderOffsets)
                    return [];
                var reader = new SurgewavePayloadReader(response.Payload.Span);
                return LeaderOffsetsResponsePayload.Read(ref reader).Offsets;
            }
            finally
            {
                if (exchangeComplete) connection.Return(); else connection.Discard();
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            LogNotAnswered(leaderId, partitions.Count, ex);
            return [];
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Leader {BrokerId} did not tell the offsets of its {Count} partitions")]
    private partial void LogNotAnswered(int brokerId, int count, Exception ex);
}
