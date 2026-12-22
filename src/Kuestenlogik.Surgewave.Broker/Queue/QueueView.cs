using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Queue;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Queue;

/// <summary>
/// Provides RabbitMQ/SQS-style queue semantics on top of Surgewave's immutable log storage.
/// <para>
/// Messages are never removed from the log — replay remains possible.
/// QueueView only tracks which offsets have been delivered, acknowledged, or need re-delivery.
/// </para>
/// <list type="bullet">
///   <item>Deliver → hides message for <see cref="QueueViewConfig.VisibilityTimeout"/>.</item>
///   <item>Ack → advances committed offset, removes from in-flight.</item>
///   <item>Nack with requeue → message immediately eligible for re-delivery.</item>
///   <item>Nack without requeue / <see cref="QueueViewConfig.MaxDeliveryCount"/> exceeded → DLQ.</item>
/// </list>
/// </summary>
public sealed class QueueView : IQueueView
{
    private readonly string _topic;
    private readonly IPartitionLog? _log;
    private readonly ITransactionOutcomes? _outcomes;
    private readonly IPayloadProducer? _deadLetters;
    private readonly LogManager? _logManager;
    private readonly QueueViewConfig _config;
    private readonly ILogger _logger;

    // In-flight messages keyed by MessageId
    private readonly ConcurrentDictionary<string, InFlightMessage> _inFlight = new();

    // Messages waiting for re-delivery (timed-out or nacked-with-requeue), by partition
    private readonly ConcurrentDictionary<int, ConcurrentQueue<InFlightMessage>> _redeliveryQueues = new();
    private readonly ChangeSignal _redelivery = new();

    // One receive at a time: two at once read the same records, and handed one out twice.
    private readonly SemaphoreSlim _receiving = new(1, 1);
    private int _lastPartition = -1;

    // Per-partition committed offsets (highest successfully acked)
    private readonly ConcurrentDictionary<int, long> _committedOffsets = new();

    // Per-partition next read offsets (used for sequential log reads)
    private readonly ConcurrentDictionary<int, long> _readOffsets = new();

    // Background timer for visibility-timeout checking
    private readonly Timer _cleanupTimer;

    // Metrics counters (Interlocked for thread-safe access)
    private long _totalAcked;
    private long _totalNacked;
    private long _totalRejected;
    private long _totalExpired;
    private long _totalRedelivered;
    private long _totalReceived;

    private bool _disposed;

    /// <summary>
    /// Initialises a QueueView over <paramref name="log"/> and, with a <paramref name="logManager"/>, the topic's
    /// other partitions.
    /// </summary>
    /// <param name="log">A partition log of the topic.</param>
    /// <param name="config">QueueView configuration.</param>
    /// <param name="logger">Logger instance.</param>
    /// <param name="logManager">
    /// Optional LogManager used to reach the topic's other partitions, to auto-create the DLQ topic and to write
    /// rejected messages. When null, <see cref="RejectAsync"/> simply removes the message without writing to a DLQ.
    /// </param>
    /// <param name="outcomes">How transactions ended (#335): messages of an open or aborted one are not delivered.</param>
    /// <param name="deadLetters">
    /// Writes rejected messages, to another broker where that one leads the DLQ topic; absent, this broker's own log.
    /// </param>
    public QueueView(
        IPartitionLog log,
        QueueViewConfig config,
        ILogger logger,
        LogManager? logManager = null,
        ITransactionOutcomes? outcomes = null,
        IPayloadProducer? deadLetters = null)
        : this(log.TopicPartition.Topic, log, config, logger, logManager, outcomes, deadLetters)
    {
    }

    /// <summary>Initialises a QueueView over the partitions <paramref name="logManager"/> has of a topic (#335).</summary>
    public QueueView(
        string topic,
        QueueViewConfig config,
        ILogger logger,
        LogManager logManager,
        ITransactionOutcomes? outcomes = null,
        IPayloadProducer? deadLetters = null)
        : this(topic, log: null, config, logger, logManager, outcomes, deadLetters)
    {
    }

    private QueueView(
        string topic, IPartitionLog? log, QueueViewConfig config, ILogger logger, LogManager? logManager,
        ITransactionOutcomes? outcomes, IPayloadProducer? deadLetters)
    {
        _topic = topic;
        _log = log;
        _config = config;
        _logger = logger;
        _logManager = logManager;
        _outcomes = outcomes;
        _deadLetters = deadLetters
            ?? (logManager is null ? null : new PayloadProducer(logManager, new PayloadProducerOptions { AutoCreateTopics = false }));

        _cleanupTimer = new Timer(
            OnCleanupTick,
            null,
            config.CleanupInterval,
            config.CleanupInterval);
    }

    // The logs of the topic's partitions this broker has.
    private IEnumerable<IPartitionLog> Logs() =>
        (_logManager is null ? [] : TopicReader.PartitionsOf(_logManager, _topic))
            .Where(l => l.TopicPartition.Partition != _log?.TopicPartition.Partition)
            .Concat(_log is null ? [] : [_log]);

    /// <summary>Gets the number of messages currently in-flight (delivered, awaiting ack).</summary>
    public int InFlightCount => _inFlight.Count;

    /// <summary>Gets the highest committed (acked) offset for the given partition, or -1 if none.</summary>
    public long CommittedOffset(int partition) =>
        _committedOffsets.TryGetValue(partition, out var v) ? v : -1L;

    /// <inheritdoc/>
    public long TotalAcked => Interlocked.Read(ref _totalAcked);

    /// <inheritdoc/>
    public long TotalNacked => Interlocked.Read(ref _totalNacked);

    /// <inheritdoc/>
    public long TotalRejected => Interlocked.Read(ref _totalRejected);

    /// <inheritdoc/>
    public long TotalExpired => Interlocked.Read(ref _totalExpired);

    /// <inheritdoc/>
    public long TotalRedelivered => Interlocked.Read(ref _totalRedelivered);

    /// <inheritdoc/>
    public long TotalReceived => Interlocked.Read(ref _totalReceived);

    /// <inheritdoc/>
    public IReadOnlyList<IInFlightMessage> GetInFlightMessages() =>
        [.. _inFlight.Values];

    // -------------------------------------------------------------------------
    // Receive
    // -------------------------------------------------------------------------

    /// <summary>
    /// Delivers the next available message(s) from the log to the caller.
    /// Re-delivery queue is checked first; then new messages are read from the log.
    /// Each returned message is placed in-flight with a visibility timeout.
    /// </summary>
    /// <param name="partition">Partition to read from.</param>
    /// <param name="maxMessages">Maximum number of messages to return.</param>
    /// <param name="consumerId">Optional consumer identifier for tracking purposes.</param>
    /// <param name="ct">Cancellation token.</param>
    public async Task<IReadOnlyList<IInFlightMessage>> ReceiveAsync(
        int partition,
        int maxMessages = 1,
        string? consumerId = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (Logs().FirstOrDefault(l => l.TopicPartition.Partition == partition) is not { } log)
            return [];
        await _receiving.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            return (await ReceiveFromAsync(log, maxMessages, consumerId, ct).ConfigureAwait(false)).Messages;
        }
        finally
        {
            _receiving.Release();
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<IInFlightMessage>> ReceiveNextAsync(
        int maxMessages = 1, string? consumerId = null, CancellationToken ct = default)
    {
        while (true)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ct.ThrowIfCancellationRequested();

            // Taken before looking, so what changes meanwhile is not missed.
            var redelivery = _redelivery.Next;
            var signals = new List<Task> { redelivery };
            if (_logManager is not null)
                signals.Add(_logManager.TopicsChanged);
            var ended = _outcomes?.Ended;

            var waitFrom = new List<(IPartitionLog Log, long Offset)>();
            await _receiving.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var logs = Logs().OrderBy(l => l.TopicPartition.Partition <= _lastPartition).ThenBy(l => l.TopicPartition.Partition).ToList();
                foreach (var log in logs)
                {
                    var seen = log.HighWatermark;
                    var (messages, next, awaitsOutcome) = await ReceiveFromAsync(log, maxMessages, consumerId, ct).ConfigureAwait(false);
                    if (messages.Count > 0)
                    {
                        _lastPartition = log.TopicPartition.Partition;
                        return messages;
                    }

                    if (awaitsOutcome && ended is not null)
                        signals.Add(ended);
                    // Past the high watermark seen: the records of an open transaction are there already.
                    waitFrom.Add((log, Math.Max(next, seen)));
                }
            }
            finally
            {
                _receiving.Release();
            }

            using var waiting = CancellationTokenSource.CreateLinkedTokenSource(ct);
            signals.AddRange(waitFrom.Select(w => (Task)w.Log.WaitForDataAsync(w.Offset, Timeout.InfiniteTimeSpan, waiting.Token)));
            // A view of no partition yet has only the signals, which a cancellation does not complete.
            await Task.WhenAny(signals).WaitAsync(ct).ConfigureAwait(false);
            await waiting.CancelAsync().ConfigureAwait(false);
        }
    }

    // The next messages of one partition; the caller holds _receiving.
    private async Task<(List<IInFlightMessage> Messages, long Next, bool AwaitsOutcome)> ReceiveFromAsync(
        IPartitionLog log, int maxMessages, string? consumerId, CancellationToken ct)
    {
        var partition = log.TopicPartition.Partition;
        var result = new List<IInFlightMessage>();

        // 1. Drain re-delivery queue first
        if (_redeliveryQueues.TryGetValue(partition, out var redeliveries))
        {
            while (result.Count < maxMessages && redeliveries.TryDequeue(out var redelivered))
            {
                redelivered.DeliveryCount++;
                redelivered.ExpiresAt = DateTimeOffset.UtcNow + _config.VisibilityTimeout;
                redelivered.ConsumerId = consumerId;
                _inFlight[redelivered.MessageId] = redelivered;
                Interlocked.Increment(ref _totalRedelivered);
                Interlocked.Increment(ref _totalReceived);
                result.Add(redelivered);
            }
        }

        // 2. Read fresh messages from the log, from the beginning of what is available
        var nextOffset = _readOffsets.GetOrAdd(partition, static (_, l) => l.LogStartOffset, log);
        var awaitsOutcome = false;
        try
        {
            while (result.Count < maxMessages)
            {
                // A message is a record's value, not a batch of the log (#333), and none of a transaction that was
                // aborted or is open still (#335).
                var read = await LogRecords.ReadCommittedAsync(log, nextOffset, maxBytes: 1_048_576, _outcomes, ct).ConfigureAwait(false);
                awaitsOutcome = read.AwaitsOutcome;
                foreach (var record in read.Records)
                {
                    if (result.Count >= maxMessages)
                        break;

                    var msg = new InFlightMessage
                    {
                        MessageId = $"{_topic}-{partition}-{record.Offset}",
                        Topic = _topic,
                        Partition = partition,
                        Offset = record.Offset,
                        Body = record.Value.ToArray(),
                        Key = record.Key.ToArray(),
                        Headers = record.Headers.ToArray(),
                        Timestamp = record.Timestamp,
                        DeliveryCount = 1,
                        ExpiresAt = DateTimeOffset.UtcNow + _config.VisibilityTimeout,
                        ConsumerId = consumerId
                    };

                    _inFlight[msg.MessageId] = msg;
                    _readOffsets[partition] = nextOffset = record.Offset + 1;
                    Interlocked.Increment(ref _totalReceived);
                    result.Add(msg);
                }

                if (result.Count > 0 || read.NextOffset <= nextOffset)
                    break;
                // Nothing but markers and aborted records: on to what follows them.
                _readOffsets[partition] = nextOffset = read.NextOffset;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex,
                "QueueView: error reading from partition {Partition} at offset {Offset}",
                partition, nextOffset);
        }

        return (result, nextOffset, awaitsOutcome);
    }

    private void Requeue(InFlightMessage message)
    {
        _redeliveryQueues.GetOrAdd(message.Partition, static _ => new ConcurrentQueue<InFlightMessage>()).Enqueue(message);
        _redelivery.Notify();
    }

    // -------------------------------------------------------------------------
    // Ack
    // -------------------------------------------------------------------------

    /// <summary>
    /// Acknowledges successful processing of a message.
    /// Removes the message from in-flight tracking and advances the committed offset.
    /// </summary>
    /// <param name="messageId">The <see cref="InFlightMessage.MessageId"/> to acknowledge.</param>
    /// <returns><c>true</c> if the message was found and acknowledged; <c>false</c> otherwise.</returns>
    public bool Ack(string messageId)
    {
        if (!_inFlight.TryRemove(messageId, out var msg))
            return false;

        // Advance committed offset (only move forward)
        _committedOffsets.AddOrUpdate(
            msg.Partition,
            msg.Offset,
            (_, existing) => Math.Max(existing, msg.Offset));

        Interlocked.Increment(ref _totalAcked);

        _logger.LogDebug(
            "QueueView Ack: {MessageId} (partition={Partition}, offset={Offset})",
            messageId, msg.Partition, msg.Offset);

        return true;
    }

    // -------------------------------------------------------------------------
    // Nack
    // -------------------------------------------------------------------------

    /// <summary>
    /// Negatively acknowledges a message.
    /// </summary>
    /// <param name="messageId">The <see cref="InFlightMessage.MessageId"/> to nack.</param>
    /// <param name="requeue">
    /// When <c>true</c> (default) the message is placed back in the re-delivery queue immediately.
    /// When <c>false</c> the message is discarded without re-delivery (equivalent to a silent drop).
    /// </param>
    /// <returns><c>true</c> if the message was found; <c>false</c> otherwise.</returns>
    public bool Nack(string messageId, bool requeue = true)
    {
        if (!_inFlight.TryRemove(messageId, out var msg))
            return false;

        Interlocked.Increment(ref _totalNacked);

        if (requeue)
        {
            Requeue(msg);
            _logger.LogDebug(
                "QueueView Nack (requeue): {MessageId} delivery={Count}",
                messageId, msg.DeliveryCount);
        }
        else
        {
            _logger.LogDebug(
                "QueueView Nack (drop): {MessageId}",
                messageId);
        }

        return true;
    }

    // -------------------------------------------------------------------------
    // Extend visibility (KIP-932 Renew)
    // -------------------------------------------------------------------------

    /// <inheritdoc />
    public bool ExtendVisibility(string messageId, TimeSpan? extension = null)
    {
        if (!_inFlight.TryGetValue(messageId, out var msg))
        {
            return false;
        }

        var now = DateTimeOffset.UtcNow;
        if (extension is { } extra)
        {
            // Add to whichever is later: the current expiry or now (a lease that already
            // expired must be renewed from "now", not from a stale past timestamp).
            var anchor = msg.ExpiresAt > now ? msg.ExpiresAt : now;
            msg.ExpiresAt = anchor + extra;
        }
        else
        {
            msg.ExpiresAt = now + _config.VisibilityTimeout;
        }

        _logger.LogDebug(
            "QueueView ExtendVisibility: {MessageId} new expiry={Expiry}",
            messageId, msg.ExpiresAt);

        return true;
    }

    // -------------------------------------------------------------------------
    // Reject (→ DLQ)
    // -------------------------------------------------------------------------

    // The record as it was, its key and headers included (#335), in a topic of one partition.
    private static async Task AppendToDlqAsync(
        IPayloadProducer deadLetters, string dlqTopic, InFlightMessage message, CancellationToken ct)
    {
        var result = await deadLetters.ProduceAsync(
            new PayloadRecord
            {
                Topic = dlqTopic,
                Partition = 0,
                Key = message.Key,
                Value = message.Body,
                Headers = message.Headers,
            },
            ct).ConfigureAwait(false);
        if (!result.IsAppended)
            throw new InvalidOperationException(result.Describe(dlqTopic));
    }

    /// <summary>
    /// Rejects a message permanently by routing it to the Dead-Letter-Queue topic and removing it from in-flight.
    /// </summary>
    /// <param name="messageId">The <see cref="InFlightMessage.MessageId"/> to reject.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns><c>true</c> if the message was found and processed; <c>false</c> otherwise.</returns>
    public async Task<bool> RejectAsync(string messageId, CancellationToken ct = default)
    {
        if (!_inFlight.TryRemove(messageId, out var msg))
            return false;

        Interlocked.Increment(ref _totalRejected);

        if (_deadLetters is not null && !string.IsNullOrEmpty(_config.DlqTopicSuffix))
        {
            var dlqTopic = _config.GetDlqTopicName(msg.Topic);
            await EnsureDlqTopicAsync(dlqTopic, ct);

            try
            {
                await AppendToDlqAsync(_deadLetters, dlqTopic, msg, ct);

                _logger.LogWarning(
                    "QueueView Reject: {MessageId} routed to DLQ topic '{DlqTopic}' after {Count} deliveries",
                    messageId, dlqTopic, msg.DeliveryCount);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex,
                    "QueueView: failed to write {MessageId} to DLQ topic '{DlqTopic}'",
                    messageId, dlqTopic);
            }
        }
        else
        {
            _logger.LogWarning(
                "QueueView Reject: {MessageId} dropped (no DLQ configured or LogManager unavailable)",
                messageId);
        }

        return true;
    }

    // -------------------------------------------------------------------------
    // Internal: visibility timeout check
    // -------------------------------------------------------------------------

    private void OnCleanupTick(object? state)
    {
        if (_disposed)
            return;

        var now = DateTimeOffset.UtcNow;
        var expired = 0;
        var dlqCandidates = new List<InFlightMessage>();

        // Snapshot expired keys first, then remove — avoids enumerate-while-modify race
        var expiredKeys = new List<string>();
        foreach (var kvp in _inFlight)
        {
            if (kvp.Value.ExpiresAt <= now)
                expiredKeys.Add(kvp.Key);
        }

        foreach (var key in expiredKeys)
        {
            if (_inFlight.TryRemove(key, out var removed))
            {
                expired++;
                Interlocked.Increment(ref _totalExpired);

                if (removed.DeliveryCount >= _config.MaxDeliveryCount)
                {
                    dlqCandidates.Add(removed);
                }
                else
                {
                    Requeue(removed);
                    _logger.LogDebug(
                        "QueueView: visibility timeout for {MessageId}, re-queued (delivery {Count}/{Max})",
                        removed.MessageId, removed.DeliveryCount, _config.MaxDeliveryCount);
                }
            }
        }

        if (expired > 0)
        {
            _logger.LogDebug(
                "QueueView cleanup tick: {Expired} messages expired, {DlqCount} sent to DLQ",
                expired, dlqCandidates.Count);
        }

        // DLQ routing for expired max-delivery messages (with error handling)
        if (dlqCandidates.Count > 0)
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    foreach (var msg in dlqCandidates)
                    {
                        if (_deadLetters is not null && !string.IsNullOrEmpty(_config.DlqTopicSuffix))
                        {
                            var dlqTopic = _config.GetDlqTopicName(msg.Topic);
                            await EnsureDlqTopicAsync(dlqTopic, CancellationToken.None);
                            await AppendToDlqAsync(_deadLetters, dlqTopic, msg, CancellationToken.None);
                        }

                        _logger.LogWarning(
                            "QueueView: {MessageId} exceeded MaxDeliveryCount ({Max}), routed to DLQ",
                            msg.MessageId, _config.MaxDeliveryCount);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "QueueView: DLQ routing failed for {Count} messages", dlqCandidates.Count);
                }
            });
        }
    }

    private async Task EnsureDlqTopicAsync(string dlqTopic, CancellationToken ct)
    {
        if (_logManager == null)
            return;

        if (_logManager.KnownTopic(dlqTopic) != null)
            return;

        try
        {
            await _logManager.CreateTopicAsync(
                dlqTopic,
                partitionCount: 1,
                replicationFactor: 1,
                config: new Dictionary<string, string>
                {
                    ["cleanup.policy"] = "delete",
                    ["retention.ms"] = (7 * 24 * 60 * 60 * 1000L).ToString()
                },
                ct);

            _logger.LogInformation("QueueView: auto-created DLQ topic '{DlqTopic}'", dlqTopic);
        }
        catch (InvalidOperationException)
        {
            // Race — already created; that's fine
        }
    }

    // -------------------------------------------------------------------------
    // IAsyncDisposable
    // -------------------------------------------------------------------------

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;
        await _cleanupTimer.DisposeAsync();
        // Wakes the receivers that wait, which find the view disposed.
        _redelivery.Notify();
        _receiving.Dispose();
    }
}
