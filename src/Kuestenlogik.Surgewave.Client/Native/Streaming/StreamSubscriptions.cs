using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Streaming;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client.Native.Streaming;

/// <summary>
/// Hands the record batches the broker pushes to the subscription each one names (#301).
/// </summary>
/// <remarks>
/// A connection has one handler per op code, and every subscription's batches come with the same one. The consumers
/// of a client registered themselves there, so the second took the first one's batches and dropped them, and the
/// first to be disposed took the second one's handler with it.
/// </remarks>
internal sealed class StreamSubscriptions
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, Action<StreamRecordPayload, int>> _subscriptions = [];

    /// <summary>
    /// Has <paramref name="onBatch"/> called with every batch pushed for <paramref name="subscriptionId"/> on
    /// <paramref name="transport"/>, and its size, in order. It must not block.
    /// </summary>
    public void Add(ISurgewaveTransport transport, string subscriptionId, Action<StreamRecordPayload, int> onBatch)
    {
        lock (_gate)
        {
            // Every time, since a client that connected again has another transport.
            transport.RegisterPushHandler(SurgewaveOpCode.FetchResponse, DeliverAsync);
            _subscriptions[subscriptionId] = onBatch;
        }
    }

    /// <summary>Ends the calls for <paramref name="subscriptionId"/>.</summary>
    public void Remove(ISurgewaveTransport? transport, string subscriptionId)
    {
        lock (_gate)
        {
            if (_subscriptions.Remove(subscriptionId) && _subscriptions.Count == 0)
                transport?.UnregisterPushHandler(SurgewaveOpCode.FetchResponse);
        }
    }

    private Task DeliverAsync(SurgewaveResponseHeader header, ReadOnlyMemory<byte> payload)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        var batch = StreamRecordPayload.Read(ref reader);

        Action<StreamRecordPayload, int>? onBatch;
        lock (_gate)
            _subscriptions.TryGetValue(batch.SubscriptionId, out onBatch);

        onBatch?.Invoke(batch, payload.Length);
        return Task.CompletedTask;
    }
}
