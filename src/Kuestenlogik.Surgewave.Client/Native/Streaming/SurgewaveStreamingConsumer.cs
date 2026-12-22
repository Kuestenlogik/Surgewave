using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Streaming;

namespace Kuestenlogik.Surgewave.Client.Native.Streaming;

/// <summary>
/// Server-push streaming consumer for Surgewave native protocol.
///
/// Opens a persistent subscription on one or more topic partitions. The broker
/// pushes record batches to the client as new data arrives, eliminating the
/// polling overhead of the pull-based <see cref="ReceiveBuilder"/> path.
///
/// Usage:
/// <code>
/// await using var consumer = await client.Messaging.SubscribeAsync(
///     "orders", partitions: [0, 1, 2], startOffset: -1);
///
/// await foreach (var msg in consumer.Records)
/// {
///     Console.WriteLine(msg.ValueString);
/// }
/// </code>
/// </summary>
public sealed class SurgewaveStreamingConsumer : IAsyncDisposable
{
    private readonly SurgewaveNativeClient _client;
    private readonly string _subscriptionId;
    private readonly string _topic;
    private readonly int[] _partitions;
    private readonly Channel<ReceivedMessage> _channel;
    private readonly CancellationTokenSource _cts;
    private readonly Task _ackTask;
    private readonly Task _connectionWatch;
    private readonly Task _handOn;

    // What the broker pushed and nobody has taken yet. Unbounded, since the connection's reader does not wait for a
    // consumer; the broker's flow control is what bounds it.
    private readonly Channel<(StreamRecordPayload Batch, int Bytes)> _batches =
        Channel.CreateUnbounded<(StreamRecordPayload, int)>(new UnboundedChannelOptions { SingleReader = true });

    // Total bytes received; used for flow-control acknowledgments
    private long _receivedBytes;
    private int _stopped;

    private const int ChannelCapacity = 4096;
    private static readonly TimeSpan AckInterval = TimeSpan.FromSeconds(5);

    private SurgewaveStreamingConsumer(
        SurgewaveNativeClient client,
        string subscriptionId,
        string topic,
        int[] partitions)
    {
        _client = client;
        _subscriptionId = subscriptionId;
        _topic = topic;
        _partitions = partitions;
        _cts = new CancellationTokenSource();

        _channel = Channel.CreateBounded<ReceivedMessage>(new BoundedChannelOptions(ChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = true,
            SingleReader = false,
            AllowSynchronousContinuations = false
        });

        _client.AddSubscription(subscriptionId, (batch, bytes) => _batches.Writer.TryWrite((batch, bytes)));

        _handOn = Task.Run(() => HandOnAsync(_cts.Token));

        // Start periodic ack background task
        _ackTask = Task.Run(() => AckLoopAsync(_cts.Token));

        _connectionWatch = EndWithTheConnectionAsync(_cts.Token);
    }

    /// <summary>
    /// Ends <see cref="Records"/> when the connection ends, with why (#281). The consumer waits for frames the
    /// broker pushes and has no request in flight that fails when the connection goes: a reader of
    /// <see cref="Records"/> waited for the next record of a broker that was gone for as long as the consumer lived.
    /// </summary>
    private async Task EndWithTheConnectionAsync(CancellationToken cancellationToken)
    {
        try
        {
            var why = await _client.ConnectionEnded.WaitAsync(cancellationToken).ConfigureAwait(false);
            _batches.Writer.TryComplete(why);
        }
        catch (OperationCanceledException)
        {
            // Disposed first: the records end without a failure.
        }
    }

    /// <summary>
    /// Subscribe to a topic and return a streaming consumer.
    /// </summary>
    /// <param name="client">Connected Surgewave native client.</param>
    /// <param name="topic">Topic to subscribe to.</param>
    /// <param name="partitions">Partitions to subscribe to. Pass empty array for all partitions.</param>
    /// <param name="startOffset">Starting offset. Use -1 for latest, -2 for earliest.</param>
    /// <param name="maxBytesPerPush">Maximum bytes the broker may push per batch.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static async Task<SurgewaveStreamingConsumer> SubscribeAsync(
        SurgewaveNativeClient client,
        string topic,
        int[] partitions,
        long startOffset = -1,
        int maxBytesPerPush = 1024 * 1024,
        CancellationToken cancellationToken = default)
    {
        var subscriptionId = Guid.NewGuid().ToString("N");

        // Build per-partition start offsets (all partitions use the same startOffset)
        var partitionOffsets = partitions.Length == 0
            ? Array.Empty<PartitionOffset>()
            : Array.ConvertAll(partitions, p => new PartitionOffset(p, startOffset));

        var payload = new SubscribePayload
        {
            SubscriptionId = subscriptionId,
            Topic = topic,
            Partitions = partitionOffsets,
            MaxBytesPerPush = maxBytesPerPush
        };

        // The consumer first, and with it the handler for what the broker pushes (#289): the broker starts pushing
        // when it has taken the subscription, which is before its answer is read here, and a frame that arrived
        // ahead of the handler was dropped.
        var consumer = new SurgewaveStreamingConsumer(client, subscriptionId, topic, partitions);

        var buffer = ArrayPool<byte>.Shared.Rent(payload.EstimateSize() + 32);
        try
        {
            var writer = new SurgewavePayloadWriter(buffer);
            payload.Write(ref writer);

            var (header, _) = await client.SendRequestAsync(
                SurgewaveOpCode.Subscribe,
                buffer.AsMemory(0, writer.Position),
                cancellationToken);

            if (header.ErrorCode != SurgewaveErrorCode.None)
                throw new ProtocolException(SurgewaveOpCode.Subscribe, header.ErrorCode);
        }
        catch
        {
            // Not subscribed: there is nothing to unsubscribe from.
            await consumer.StopAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return consumer;
    }

    /// <summary>
    /// Stream of records pushed by the broker. Enumerate this with <c>await foreach</c>.
    /// The enumeration ends when the consumer is disposed, and fails with an <see cref="IOException"/> that says
    /// why once the connection to the broker has ended and the records received before that have been read.
    /// </summary>
    public IAsyncEnumerable<ReceivedMessage> Records => ReadRecordsAsync(_cts.Token);

    private async IAsyncEnumerable<ReceivedMessage> ReadRecordsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var msg in _channel.Reader.ReadAllAsync(cancellationToken))
        {
            yield return msg;
        }
    }

    /// <summary>
    /// Hands the pushed batches on as records, one after the other and as fast as they are read. Ends with the
    /// batches, and then as they did: with why the connection ended, or without a failure.
    /// </summary>
    private async Task HandOnAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var (batch, bytes) in _batches.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                foreach (var msg in batch.Messages)
                {
                    await _channel.Writer.WriteAsync(
                        new ReceivedMessage(msg.Offset, msg.Timestamp, msg.Key, msg.Value, msg.Headers),
                        cancellationToken).ConfigureAwait(false);
                    Interlocked.Add(ref _receivedBytes, bytes);
                }
            }

            _channel.Writer.TryComplete();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _channel.Writer.TryComplete();
        }
        catch (Exception why)
        {
            _channel.Writer.TryComplete(why);
        }
    }

    /// <summary>
    /// Periodically send StreamAck to allow the broker to advance its flow-control window.
    /// </summary>
    private async Task AckLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(AckInterval, cancellationToken);

                var acked = Interlocked.Exchange(ref _receivedBytes, 0);
                if (acked <= 0)
                    continue;

                var ackPayload = new StreamAckPayload
                {
                    SubscriptionId = _subscriptionId,
                    AcknowledgedBytes = acked
                };

                var buffer = ArrayPool<byte>.Shared.Rent(ackPayload.EstimateSize() + 16);
                try
                {
                    var writer = new SurgewavePayloadWriter(buffer);
                    ackPayload.Write(ref writer);

                    await _client.SendRequestAsync(
                        SurgewaveOpCode.StreamAck,
                        buffer.AsMemory(0, writer.Position),
                        cancellationToken);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown
        }
        catch
        {
            // Don't crash the consumer on ack failure
        }
    }

    /// <summary>
    /// Send Unsubscribe and release resources.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);

        // Best-effort Unsubscribe
        try
        {
            var unsubPayload = new UnsubscribePayload { SubscriptionId = _subscriptionId };
            var buffer = ArrayPool<byte>.Shared.Rent(unsubPayload.EstimateSize() + 16);
            try
            {
                var writer = new SurgewavePayloadWriter(buffer);
                unsubPayload.Write(ref writer);

                await _client.SendRequestAsync(
                    SurgewaveOpCode.Unsubscribe,
                    buffer.AsMemory(0, writer.Position),
                    CancellationToken.None);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
        catch
        {
            // Ignore errors on cleanup
        }
    }

    // Ends the consumer on this side: its tasks, its records and its handler. Once.
    private async Task StopAsync()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
            return;

        // Stop the ack loop and channel producer
        await _cts.CancelAsync().ConfigureAwait(false);
        _batches.Writer.TryComplete();
        await _handOn.ConfigureAwait(false);

        try { await _ackTask.ConfigureAwait(false); } catch (OperationCanceledException) { }
        await _connectionWatch.ConfigureAwait(false);

        _client.RemoveSubscription(_subscriptionId);

        _cts.Dispose();
    }
}
