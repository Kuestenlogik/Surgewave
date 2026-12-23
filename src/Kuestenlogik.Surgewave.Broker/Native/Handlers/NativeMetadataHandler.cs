using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Broker.Native.Handlers;

/// <summary>
/// Handler for native protocol metadata operations: Ping, GetMetadata.
/// </summary>
public sealed class NativeMetadataHandler : INativeRequestHandler
{
    private readonly LogManager _logManager;
    private readonly Func<Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView?>? _cluster;

    /// <inheritdoc/>
    public IEnumerable<SurgewaveOpCode> SupportedOpCodes =>
    [
        SurgewaveOpCode.Ping,
        SurgewaveOpCode.GetMetadata
    ];

    /// <summary>Creates the native metadata handler.</summary>
    public NativeMetadataHandler(LogManager logManager, Func<Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView?>? cluster = null)
    {
        _cluster = cluster;
        _logManager = logManager;
    }

    /// <inheritdoc/>
    public Task HandleAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        return context.Header.OpCode switch
        {
            SurgewaveOpCode.Ping => HandlePingAsync(context, cancellationToken),
            SurgewaveOpCode.GetMetadata => HandleGetMetadataAsync(context, payload, cancellationToken),
            _ => Task.CompletedTask
        };
    }

    private async Task HandlePingAsync(NativeRequestContext context, CancellationToken cancellationToken)
    {
        var payload = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.Pong,
            SurgewaveErrorCode.None, payload, cancellationToken);
    }

    private async Task HandleGetMetadataAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        var topicCount = reader.ReadInt16();

        using var writer = new BigEndianWriter();

        List<TopicMetadata> topics;
        if (topicCount == 0)
        {
            topics = [.. _logManager.KnownTopics()];
        }
        else
        {
            topics = new List<TopicMetadata>();
            for (int i = 0; i < topicCount; i++)
            {
                var name = reader.ReadString();
                if (name != null)
                {
                    var metadata = _logManager.KnownTopic(name);
                    if (metadata != null)
                    {
                        topics.Add(metadata);
                    }
                }
            }
        }

        // What the client may not see is not there for it.
        topics.RemoveAll(topic => !context.Caller.MaySee(topic.Name));

        // The brokers a client may be sent to, neither dead nor fenced (#336), and who leads each partition (#299). A broker that runs alone is the only one and
        // leads everything, which is what this answered in a cluster of three as well.
        var cluster = _cluster?.Invoke();
        var brokers = cluster?.Brokers.Where(b => b.IsAlive && !b.IsFenced).ToList() is { Count: > 0 } live
            ? live.Select(b => (b.Broker.BrokerId, Endpoint: b.Broker.EndpointFor(context.Listener))).ToList()
            : [(context.Config.BrokerId, context.Config.EndpointFor(context.Listener))];
        writer.Write((short)brokers.Count);
        foreach (var (brokerId, (host, port)) in brokers)
        {
            writer.Write(brokerId);
            writer.WriteString(host);
            writer.Write(port);
        }

        // Write topic metadata
        writer.Write((short)topics.Count);
        foreach (var topic in topics)
        {
            writer.Write((short)0); // error code
            writer.WriteString(topic.Name);
            writer.Write(topic.PartitionCount);

            for (int i = 0; i < topic.PartitionCount; i++)
            {
                // A partition without a leader is told as one (#298): nobody takes a request for it now.
                var leader = cluster?.Partition(new TopicPartition { Topic = topic.Name, Partition = i })?.Leader
                    ?? context.Config.BrokerId;
                writer.Write((short)(leader < 0 ? SurgewaveErrorCode.NotLeader : SurgewaveErrorCode.None)); // partition error
                writer.Write(i); // partition id
                writer.Write(leader); // leader id, -1 without one
            }
        }

        await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.GetMetadata,
            SurgewaveErrorCode.None, writer.AsMemory(), cancellationToken);
    }
}
