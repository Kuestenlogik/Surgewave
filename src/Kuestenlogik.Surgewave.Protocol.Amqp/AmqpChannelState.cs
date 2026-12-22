using System.Collections.Concurrent;

namespace Kuestenlogik.Surgewave.Protocol.Amqp;

/// <summary>A consumer: the loop that delivers to it, and what stops that.</summary>
internal sealed class AmqpConsumer
{
    private readonly CancellationTokenSource _stopping;
    private readonly Task _loop;

    public AmqpConsumer(CancellationToken channelClosing, Func<CancellationToken, Task> loop)
    {
        _stopping = CancellationTokenSource.CreateLinkedTokenSource(channelClosing);
        _loop = loop(_stopping.Token);
    }

    /// <summary>Ends the consumer; nothing is delivered to it once this completes.</summary>
    public async Task StopAsync()
    {
        using (_stopping)
        {
            await _stopping.CancelAsync().ConfigureAwait(false);
            await _loop.ConfigureAwait(false);
        }
    }
}

/// <summary>
/// Tracks per-channel AMQP state: declared exchanges, queues, bindings, and active consumers.
/// </summary>
internal sealed class AmqpChannelState : IDisposable
{
    /// <summary>Channel number (1-based).</summary>
    public ushort ChannelNumber { get; }

    /// <summary>Exchanges declared on this channel: name → type.</summary>
    public Dictionary<string, AmqpExchangeType> Exchanges { get; } = new(StringComparer.Ordinal);

    /// <summary>Queues declared on this channel: queue name → Surgewave topic.</summary>
    public Dictionary<string, string> Queues { get; } = new(StringComparer.Ordinal);

    /// <summary>Queue bindings: queue name → (exchange name, routing key).</summary>
    public Dictionary<string, (string Exchange, string RoutingKey)> Bindings { get; } = new(StringComparer.Ordinal);

    /// <summary>The consumers of this channel by consumer tag, which end with it.</summary>
    public Dictionary<string, AmqpConsumer> Consumers { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Maps AMQP delivery tags to Surgewave offsets for offset-commit on Ack (fallback path, no QueueView).
    /// Key: deliveryTag, Value: (topic, partition, offset).
    /// </summary>
    public ConcurrentDictionary<ulong, (string Topic, int Partition, long Offset)> DeliveryTagToOffset { get; } = [];

    /// <summary>Highest committed offset per topic-partition (fallback path, no QueueView).</summary>
    public Dictionary<(string Topic, int Partition), long> CommittedOffsets { get; } = [];

    /// <summary>
    /// Maps AMQP delivery tags to QueueView message IDs (used when QueueView is active).
    /// Key: deliveryTag, Value: QueueView message ID string.
    /// </summary>
    public ConcurrentDictionary<ulong, string> DeliveryTagToMessageId { get; } = [];

    /// <summary>The delivery tags of this channel.</summary>
    public AmqpDeliveryTagCounter DeliveryTags { get; } = new();

    /// <summary>The publish whose frames are arriving on this channel.</summary>
    public AmqpPendingPublish Pending { get; } = new();

    /// <summary>
    /// The number the last publish has in confirm mode (Confirm.Select), counted from 1 since it was selected; null
    /// outside of it.
    /// </summary>
    public ulong? Confirmed { get; set; }

    /// <summary>Cancelled when the channel closes, or its connection.</summary>
    public CancellationTokenSource Closing { get; }

    /// <summary>Max tracked delivery tags before pruning oldest entries.</summary>
    private const int MaxTrackedDeliveryTags = 100_000;

    public AmqpChannelState(ushort channelNumber, CancellationToken connectionClosing = default)
    {
        ChannelNumber = channelNumber;
        Closing = CancellationTokenSource.CreateLinkedTokenSource(connectionClosing);
    }

    /// <inheritdoc />
    public void Dispose() => Closing.Dispose();

    /// <summary>
    /// Prunes oldest delivery tag entries if dictionaries exceed the limit.
    /// Called periodically during consume to prevent unbounded memory growth.
    /// </summary>
    public void PruneIfNeeded()
    {
        if (DeliveryTagToOffset.Count > MaxTrackedDeliveryTags)
        {
            var oldest = DeliveryTagToOffset.Keys.Order().Take(DeliveryTagToOffset.Count / 2).ToList();
            foreach (var key in oldest)
                DeliveryTagToOffset.TryRemove(key, out _);
        }

        if (DeliveryTagToMessageId.Count > MaxTrackedDeliveryTags)
        {
            var oldest = DeliveryTagToMessageId.Keys.Order().Take(DeliveryTagToMessageId.Count / 2).ToList();
            foreach (var key in oldest)
                DeliveryTagToMessageId.TryRemove(key, out _);
        }
    }
}
