using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Client.Native.Operations.ConsumerGroups;
using Kuestenlogik.Surgewave.Client.Serialization;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// A strongly-typed Surgewave consumer with optional handler-based dispatch.
/// </summary>
/// <typeparam name="TKey">The key type.</typeparam>
/// <typeparam name="TValue">The value type.</typeparam>
/// <example>
/// <code>
/// // Option 1: Manual consumption with pattern matching
/// await using var consumer = new SurgewaveConsumer&lt;string, OrderEvent&gt;(options =>
/// {
///     options.BootstrapServers = "localhost:9092";
///     options.ValueDeserializer = Serializers.PolymorphicJsonDeserializer&lt;OrderEvent&gt;(
///         typeof(OrderCreated), typeof(OrderShipped));
/// });
/// consumer.Subscribe("orders");
///
/// var result = await consumer.ConsumeAsync();
/// switch (result?.Value)
/// {
///     case OrderCreated created: Console.WriteLine($"Created: {created.OrderId}"); break;
///     case OrderShipped shipped: Console.WriteLine($"Shipped: {shipped.TrackingNumber}"); break;
/// }
///
/// // Option 2: Handler-based dispatch
/// consumer.OnMessage&lt;OrderCreated&gt;(async (msg, ct) =>
/// {
///     Console.WriteLine($"Order created: {msg.Value.OrderId}");
/// });
/// consumer.OnMessage&lt;OrderShipped&gt;(async (msg, ct) =>
/// {
///     Console.WriteLine($"Order shipped: {msg.Value.TrackingNumber}");
/// });
/// await consumer.ConsumeLoopAsync(cancellationToken);
/// </code>
/// </example>
public sealed class SurgewaveConsumer<TKey, TValue> : IConsumer<TKey, TValue>
{
    private readonly SurgewaveConsumerOptions<TKey, TValue> _options;
    private SurgewaveNativeClient _client;
    private readonly List<string> _subscribedTopics = [];
    private readonly Dictionary<(string topic, int partition), long> _offsets = [];
    // Already-decoded batch buffer per (topic,partition): the facade fetches a whole batch, so
    // serve its remaining messages by cursor instead of re-fetching + re-decoding one full batch
    // per delivered message (#80). Single-consumer-thread contract, same as _offsets. Invalidated
    // on Assign/Seek/retention-jump/reconnect so a relocated offset never serves a stale record.
    private readonly Dictionary<(string topic, int partition), (List<ReceivedMessage> Messages, int Index)> _decodedBuffers = [];
    // Opt-in background prefetch (#80 C2): at most ONE in-flight fetch per partition
    // (single-flight), armed when a fresh batch is adopted. A prefetched result is only
    // ever adopted when its generation AND start offset still match the consumer state;
    // Seek/Assign/reconnect/rebalance bump the generation so a stale result can never
    // serve. Prefetch tasks swallow every error and return null — the synchronous fetch
    // path owns error handling, reconnect and the retention jump. Commit safety:
    // prefetching never touches _offsets. Single-consumer-thread contract, same as
    // _offsets.
    private readonly Dictionary<(string topic, int partition), PrefetchState> _prefetches = [];
    private int _prefetchGeneration;
    // Cancels in-flight prefetch fetches on disconnect/dispose. Without it, an orphaned
    // prefetch awaiting a pipelined TCP response would hang forever after the transport
    // is disposed (the reader loop exits without faulting pending requests) and leak
    // its pooled buffers. Renewed on reconnect so new prefetches work again.
    private CancellationTokenSource _prefetchCts = new();

    private sealed record PrefetchState(Task<ReceiveResult?> Fetch, long StartOffset, int Generation);
    private readonly Dictionary<Type, Func<ConsumeResult<TKey, TValue>, CancellationToken, Task>> _handlers = [];
    private readonly HashSet<(string topic, int partition)> _pausedPartitions = [];
    private Func<ConsumeResult<TKey, TValue>, CancellationToken, Task>? _defaultHandler;
    private bool _disposed;
    private bool _isConnected;
    private int _reconnectAttempts;

    // The connection, made once: by CreateAsync up front, or by the first call that needs the broker for a
    // consumer built with a constructor. A failed attempt is dropped so the next call tries again.
    private readonly Lock _connectLock = new();
    private Task? _connect;

    // Group membership; null without a group id. It DETECTS that the group has to be joined again; the assignment is
    // given up and taken on by the consumer thread (Kafka's model): _offsets, _decodedBuffers and _prefetches are
    // plain dictionaries with one owner (#116).
    private readonly ConsumerGroupMembership? _group;

    // Finding out the partitions to consume, by joining the group or by asking for the topics' partitions. It goes on
    // when the consume that began it runs into its timeout, and a later one takes its result over (#45): a group's
    // join takes as long as its slowest member, and one that starts over with every poll never gets through.
    private Task<Dictionary<(string Topic, int Partition), long>>? _assigning;
    private int _assigningTopics;
    private bool _initialized;
    private CancellationTokenSource _stopAssigning = new();

    // How long the last commit and the goodbye to the group may hold up a dispose.
    private static readonly TimeSpan FarewellLimit = TimeSpan.FromSeconds(5);

    // Auto-commit is poll-driven, again like Kafka: committing from a timer task would
    // read _offsets from a second thread (#116).
    private long _lastAutoCommitTicks;

    /// <summary>
    /// Event raised when the consumer disconnects from the broker.
    /// </summary>
    public event EventHandler<DisconnectedEventArgs>? Disconnected;

    /// <summary>
    /// Event raised when the consumer reconnects to the broker.
    /// </summary>
    public event EventHandler? Reconnected;

    /// <summary>
    /// Event raised when partitions are assigned (for consumer groups).
    /// </summary>
    public event EventHandler<PartitionsAssignedEventArgs>? PartitionsAssigned;

    /// <summary>
    /// Event raised when partitions are revoked (for consumer groups).
    /// </summary>
    public event EventHandler<PartitionsRevokedEventArgs>? PartitionsRevoked;

    /// <inheritdoc />
    public ProtocolType Protocol => ProtocolType.SurgewaveNative;

    /// <inheritdoc />
    public bool IsConnected => _isConnected;

    /// <summary>
    /// The id the consumer group knows this consumer by; null before it has joined one.
    /// </summary>
    public string? MemberId => _group?.MemberId;

    /// <inheritdoc />
    public IReadOnlyList<(string topic, int partition)> Assignment => _offsets.Keys.ToList();

    /// <summary>
    /// Gets the set of currently paused partitions.
    /// </summary>
    public IReadOnlySet<(string topic, int partition)> PausedPartitions => _pausedPartitions;

    // Internal methods to raise rebalance events (for future consumer group implementation)
    internal void OnPartitionsAssigned(IReadOnlyList<(string Topic, int Partition)> partitions)
        => PartitionsAssigned?.Invoke(this, new PartitionsAssignedEventArgs(partitions));

    internal void OnPartitionsRevoked(IReadOnlyList<(string Topic, int Partition)> partitions)
        => PartitionsRevoked?.Invoke(this, new PartitionsRevokedEventArgs(partitions) { Lost = _group is { Dropped: true } });

    /// <summary>
    /// Creates a new consumer with configuration. It connects on the first call that needs the broker
    /// (subscribe, consume, lag), so the constructor never waits on the network; <c>CreateAsync</c> connects up
    /// front and reports an unreachable broker there.
    /// </summary>
    public SurgewaveConsumer(Action<SurgewaveConsumerOptions<TKey, TValue>> configure)
    {
        _options = new SurgewaveConsumerOptions<TKey, TValue>();
        configure(_options);
        _options.Validate();

        _client = CreateClient(_options);
        _group = CreateMembership();
    }

    /// <summary>
    /// Creates a new consumer with an options object. It connects on the first call that needs the broker
    /// (subscribe, consume, lag), so the constructor never waits on the network; <c>CreateAsync</c> connects up
    /// front and reports an unreachable broker there.
    /// </summary>
    public SurgewaveConsumer(SurgewaveConsumerOptions<TKey, TValue> options)
    {
        _options = options;
        _options.Validate();

        _client = CreateClient(_options);
        _group = CreateMembership();
    }

    /// <summary>
    /// Builds the native client — over the injected test transport when the
    /// options carry one (#102), over a real connection otherwise.
    /// </summary>
    private static SurgewaveNativeClient CreateClient(
        SurgewaveConsumerOptions<TKey, TValue> options, ILogger? logger = null)
        => options.TransportFactory is { } factory
            ? new SurgewaveNativeClient(factory())
            : new SurgewaveNativeClient(options.BootstrapServers!, options.Transport, logger: logger)
            {
                ConnectTimeout = TimeSpan.FromMilliseconds(options.ConnectTimeoutMs),
                ResponseTimeout = TimeSpan.FromMilliseconds(options.ResponseTimeoutMs),
                Sasl = options.Sasl
            };

    private SurgewaveConsumer(SurgewaveConsumerOptions<TKey, TValue> options, SurgewaveNativeClient client)
    {
        _options = options;
        _client = client;
        _isConnected = true;
        _reconnectAttempts = 0;
        _connect = Task.CompletedTask; // CreateAsync connected it
        _group = CreateMembership();
    }

    private ConsumerGroupMembership? CreateMembership()
    {
        if (string.IsNullOrEmpty(_options.GroupId))
            return null;

        var group = new ConsumerGroupMembership(
            () => _client, _options.GroupId, _options.ClientId ?? "surgewave-consumer",
            _options.SessionTimeoutMs, _options.MaxPollIntervalMs, _options.HeartbeatIntervalMs);
        group.HeartbeatFailed += () => _isConnected = false;
        return group;
    }

    /// <summary>
    /// Creates a new consumer asynchronously (preferred over constructor in async contexts).
    /// </summary>
#pragma warning disable CA2000 // Client ownership transfers to returned consumer
    public static async Task<SurgewaveConsumer<TKey, TValue>> CreateAsync(
        Action<SurgewaveConsumerOptions<TKey, TValue>> configure,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var options = new SurgewaveConsumerOptions<TKey, TValue>();
        configure(options);
        options.Validate();

        var client = CreateClient(options, logger);
        try
        {
            await client.ConnectAsync(cancellationToken);
        }
        catch
        {
            await client.DisposeAsync();
            throw;
        }

        return new SurgewaveConsumer<TKey, TValue>(options, client);
    }

    /// <summary>
    /// Creates a new consumer asynchronously (preferred over constructor in async contexts).
    /// </summary>
    public static async Task<SurgewaveConsumer<TKey, TValue>> CreateAsync(
        SurgewaveConsumerOptions<TKey, TValue> options,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        options.Validate();

        var client = CreateClient(options, logger);
        try
        {
            await client.ConnectAsync(cancellationToken);
        }
        catch
        {
            await client.DisposeAsync();
            throw;
        }

        return new SurgewaveConsumer<TKey, TValue>(options, client);
    }
#pragma warning restore CA2000

    /// <summary>
    /// Connects on first use. Concurrent first calls share one attempt; each waits only as long as its own token
    /// allows, without cancelling the attempt for the others.
    /// </summary>
    private Task EnsureConnectedAsync(CancellationToken cancellationToken)
    {
        Task connect;
        lock (_connectLock)
        {
            if (_connect is null || _connect.IsFaulted || _connect.IsCanceled)
                _connect = ConnectFirstAsync(_client);
            connect = _connect;
        }
        return connect.IsCompletedSuccessfully ? Task.CompletedTask : connect.WaitAsync(cancellationToken);
    }

    private async Task ConnectFirstAsync(SurgewaveNativeClient client)
    {
        try
        {
            await client.ConnectAsync(CancellationToken.None).ConfigureAwait(false);
            _isConnected = true;
            _reconnectAttempts = 0;
        }
        catch (Exception ex)
        {
            _isConnected = false;
            if (ex is BrokerConnectionException)
                throw;

            throw ConnectionFailure($"Failed to connect to broker at {_options.BootstrapServers}", ex);
        }
    }

    private BrokerConnectionException ConnectionFailure(string message, Exception cause)
    {
        var (host, port) = BrokerAddress.ParseFirst(_options.BootstrapServers!);
        return new BrokerConnectionException(message, host, port, cause);
    }

    /// <summary>
    /// Subscribe to topics, in addition to those subscribed to already. Partition discovery and consumer group join
    /// happen lazily on the next consume.
    /// </summary>
    public void Subscribe(params string[] topics)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        foreach (var topic in topics)
        {
            if (_subscribedTopics.Contains(topic))
                continue;
            _subscribedTopics.Add(topic);
            _initialized = false;
        }
    }

    /// <summary>
    /// Subscribe to topics asynchronously with immediate partition discovery and consumer group support.
    /// </summary>
    public async Task SubscribeAsync(CancellationToken cancellationToken = default, params string[] topics)
    {
        Subscribe(topics);
        await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);
        await EnsureAssignedAsync(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Gives up every subscription and every partition, and leaves the consumer group.
    /// </summary>
    public async Task UnsubscribeAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await StopAssigningAsync().ConfigureAwait(false);
        _stopAssigning.Dispose();
        _stopAssigning = new CancellationTokenSource();
        await GiveUpAssignmentAsync(cancellationToken).ConfigureAwait(false);
        _subscribedTopics.Clear();
        _pausedPartitions.Clear();
        _initialized = false;
        if (_group is not null)
            await _group.LeaveAsync(_client, cancellationToken).ConfigureAwait(false);
    }

    private async Task StopAssigningAsync()
    {
        await _stopAssigning.CancelAsync().ConfigureAwait(false);
        if (_assigning is not { } assigning)
            return;
        _assigning = null;
        await ((Task)assigning).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>
    /// Sees to it that the consumer has the partitions it is to consume, and says whether it has: false when
    /// <paramref name="timeout"/> ran out first. Runs on the consumer thread, which alone changes the assignment.
    /// </summary>
    private async Task<bool> EnsureAssignedAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_assigning is null)
            {
                if (_subscribedTopics.Count == 0 || (_initialized && _group is not { RejoinDue: true }))
                    return true;
                if (_offsets.Count > 0 && _group is not null)
                    await GiveUpAssignmentAsync(cancellationToken).ConfigureAwait(false);
                _assigningTopics = _subscribedTopics.Count;
                _assigning = FindPositionsAsync([.. _subscribedTopics], [.. _offsets.Keys], _stopAssigning.Token);
            }

            var assigning = _assigning;
            try
            {
                var positions = await assigning.WaitAsync(timeout.TotalMilliseconds > int.MaxValue ? Timeout.InfiniteTimeSpan : timeout, cancellationToken).ConfigureAwait(false);
                _assigning = null;
                TakeOver(positions);
                return true;
            }
            catch (TimeoutException) when (!assigning.IsFaulted)
            {
                return false;
            }
            catch (Exception ex) when (assigning.IsFaulted || assigning.IsCanceled)
            {
                // The next consume starts over.
                _assigning = null;
                if (!IsConnectionError(ex))
                    throw;
                await HandleDisconnectionAsync(ex, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private void TakeOver(Dictionary<(string Topic, int Partition), long> positions)
    {
        foreach (var (partition, offset) in positions)
            _offsets[partition] = offset;

        // A member can be without a partition, when the group has more members than partitions. A topic without one
        // does not exist yet, and is asked for again; so is everything after a subscription to one more topic.
        _initialized = _assigningTopics == _subscribedTopics.Count && (_group is not null || _offsets.Count > 0);
        if (_group is not null || positions.Count > 0)
            OnPartitionsAssigned([.. positions.Keys]);
    }

    /// <summary>
    /// Gives the partitions up before the group is joined again or left: what was consumed is committed first, as
    /// Kafka's consumer does, so that whoever gets a partition goes on where this consumer stopped.
    /// </summary>
    private async Task GiveUpAssignmentAsync(CancellationToken cancellationToken)
    {
        if (_offsets.Count == 0)
            return;

        if (_options.EnableAutoCommit && _group is { MemberId: not null, Dropped: false })
        {
            try
            {
                await CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // As with every auto-commit: what is not committed is consumed again.
            }
        }

        OnPartitionsRevoked([.. _offsets.Keys]);
        _offsets.Clear();

        // Nothing decoded or fetched for the old assignment may serve or adopt (#80/#80 C2), as after a reconnect.
        _decodedBuffers.Clear();
        _prefetches.Clear();
        _prefetchGeneration++;
    }

    // Beside the consumer thread: touches none of its state.
    private async Task<Dictionary<(string Topic, int Partition), long>> FindPositionsAsync(
        IReadOnlyList<string> topics, HashSet<(string Topic, int Partition)> known, CancellationToken cancellationToken)
    {
        // Triggers auto-creation if enabled.
        if (_group is not { MemberId: not null })
            await EnsureTopicsExistAsync(topics, cancellationToken).ConfigureAwait(false);

        IReadOnlyList<(string Topic, int Partition)> partitions = _group is not null
            ? await _group.JoinAsync(_client, topics, cancellationToken).ConfigureAwait(false)
            : [.. (await PartitionsOfAsync(topics, cancellationToken).ConfigureAwait(false)).Where(p => !known.Contains(p))];

        var positions = new Dictionary<(string Topic, int Partition), long>();
        foreach (var (topic, partition) in partitions)
            positions[(topic, partition)] = await StartPositionAsync(topic, partition, cancellationToken).ConfigureAwait(false);
        return positions;
    }

    private async Task<List<(string Topic, int Partition)>> PartitionsOfAsync(IReadOnlyList<string> topics, CancellationToken cancellationToken)
    {
        var known = (await _client.Topics.ListAsync(cancellationToken).ConfigureAwait(false))
            .ToDictionary(t => t.Name, t => t.PartitionCount);
        return [.. topics.SelectMany(topic => Enumerable.Range(0, known.GetValueOrDefault(topic)).Select(p => (topic, p)))];
    }

    private async Task<long> StartPositionAsync(string topic, int partition, CancellationToken cancellationToken)
    {
        if (_group is not null)
        {
            var committed = -1L;
            try
            {
                committed = await _client.Groups.FetchOffsetAsync(_options.GroupId!, topic, partition, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is SurgewaveProtocolException or ProtocolException)
            {
                // No committed offset to be had: the reset below decides.
            }

            // A committed offset beyond the topic's end, of a topic created again say, would wait for records that
            // never come; Kafka resets an offset out of range as well.
            if (committed >= 0
                && committed <= await _client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false))
            {
                return committed;
            }
        }

        return _options.AutoOffsetReset == AutoOffsetReset.Earliest
            ? await _client.Messaging.GetEarliestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false)
            : await _client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Ensure all subscribed topics exist on the broker by triggering auto-creation.
    /// Sends a ListOffsets request for partition 0 of each topic, which causes the broker
    /// to auto-create the topic if AutoCreateTopics is enabled.
    /// Respects TopicDiscoveryTimeoutMs for waiting.
    /// </summary>
    private async Task EnsureTopicsExistAsync(IReadOnlyList<string> topics, CancellationToken cancellationToken)
    {
        var startTime = DateTime.UtcNow;
        var pendingTopics = new HashSet<string>(topics);

        while (pendingTopics.Count > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var created = new List<string>();
            foreach (var topic in pendingTopics)
            {
                try
                {
                    // GetEarliestOffsetAsync triggers auto-creation on the broker (ListOffsets handler)
                    await _client.Messaging.GetEarliestOffsetAsync(topic, 0, cancellationToken);
                    created.Add(topic);
                }
                catch (ProtocolException)
                {
                    // Topic could not be created (AutoCreateTopics disabled) — will be retried or timeout
                }
            }

            foreach (var topic in created)
                pendingTopics.Remove(topic);

            if (pendingTopics.Count == 0)
                break;

            // Check timeout
            var elapsed = DateTime.UtcNow - startTime;
            if (_options.TopicDiscoveryTimeoutMs == 0)
            {
                throw new TopicPartitionException(
                    $"Topics not found: {string.Join(", ", pendingTopics)}. " +
                    "Set TopicDiscoveryTimeoutMs > 0 to wait for topics to be created.");
            }

            if (_options.TopicDiscoveryTimeoutMs > 0 && elapsed.TotalMilliseconds >= _options.TopicDiscoveryTimeoutMs)
            {
                throw new TopicPartitionException(
                    $"Timeout waiting for topics: {string.Join(", ", pendingTopics)}. " +
                    $"Waited {elapsed.TotalSeconds:F1}s (TopicDiscoveryTimeoutMs={_options.TopicDiscoveryTimeoutMs}).");
            }

            await Task.Delay(_options.TopicDiscoveryRetryIntervalMs, cancellationToken);
        }
    }

    /// <summary>
    /// Assign specific topic-partition.
    /// </summary>
    public void Assign(string topic, int partition, long offset = 0)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _offsets[(topic, partition)] = offset;
        _decodedBuffers.Remove((topic, partition)); // offset moved — a stale buffer must not serve (#80)
        _prefetchGeneration++; // an in-flight prefetch for the old position must not adopt (#80 C2)
    }

    /// <summary>
    /// Consume a single message.
    /// </summary>
    public async Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(CancellationToken cancellationToken = default)
    {
        return await ConsumeAsync(TimeSpan.FromMilliseconds(_options.MaxPollIntervalMs), cancellationToken);
    }

    /// <summary>
    /// Consume a single message with timeout.
    /// </summary>
    /// <exception cref="BrokerConnectionException">Thrown when connection fails and auto-reconnect is disabled or exhausted.</exception>
    public async Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);

        // The first consume after Subscribe() finds out the partitions, and one after a heartbeat that said so
        // joins the group again. That and auto-commit run on this thread, so consumer state has exactly one
        // writer (#116).
        if (!await EnsureAssignedAsync(timeout, cancellationToken).ConfigureAwait(false))
            return null;

        await MaybeAutoCommitAsync(cancellationToken).ConfigureAwait(false);

        // Without a partition of its own a member waits for the next rebalance.
        if (_offsets.Count == 0 && !(_initialized && _group is not null))
            throw new InvalidConfigurationException("Topics", null, "No topics subscribed or assigned. Use Subscribe() or Assign() first");

        foreach (var ((topic, partition), offset) in _offsets.ToList())
        {
            if (offset < 0) continue; // Skip if offset is -1 (latest, not yet determined)
            if (_pausedPartitions.Contains((topic, partition))) continue; // Skip paused partitions

            // Serve from the already-decoded buffer before issuing any fetch (#80). Semantics are
            // unchanged: we keep the Offset>=offset filter, advance _offsets by exactly +1 per
            // served message, and deserialize after advancing — identical to the fetch path below.
            if (_decodedBuffers.TryGetValue((topic, partition), out var buffered))
            {
                var idx = buffered.Index;
                while (idx < buffered.Messages.Count && buffered.Messages[idx].Offset < offset)
                    idx++;

                if (idx < buffered.Messages.Count)
                {
                    // A fetch would have observed cancellation here; a buffered serve must too.
                    cancellationToken.ThrowIfCancellationRequested();
                    var bufMsg = buffered.Messages[idx];
                    // Deserialize BEFORE advancing: if the deserializer throws, the
                    // position must not move, or auto-commit would commit an offset that
                    // was never delivered (silent loss). The next call retries this record.
                    var bufferedResult = await BuildConsumeResultAsync(topic, partition, bufMsg, cancellationToken).ConfigureAwait(false);
                    // The deserializer awaited — discard if the partition was relocated
                    // meanwhile (background rebalance), same guard as the fetch path.
                    if (!_offsets.TryGetValue((topic, partition), out var offsetAfterDecode) || offsetAfterDecode != offset)
                        continue;
                    _decodedBuffers[(topic, partition)] = (buffered.Messages, idx + 1);
                    _offsets[(topic, partition)] = bufMsg.Offset + 1;
                    return bufferedResult;
                }

                _decodedBuffers.Remove((topic, partition)); // exhausted — fall through to fetch
            }

            try
            {
                ReceiveResult? result = null;

                // Adopt a matching background prefetch instead of fetching (#80 C2).
                // The entry is removed unconditionally: adopted or stale, the slot must
                // free up so a new prefetch can arm for this partition.
                if (_prefetches.Remove((topic, partition), out var prefetch)
                    && prefetch.Generation == _prefetchGeneration
                    && prefetch.StartOffset == offset)
                {
                    var prefetched = await prefetch.Fetch.WaitAsync(cancellationToken).ConfigureAwait(false);
                    // Only a non-empty result is adopted; empty/failed prefetches fall
                    // through to the synchronous fetch, which owns long-polling, the
                    // retention jump and connection-error handling.
                    if (prefetched is { Messages.Count: > 0 })
                        result = prefetched;
                }

                if (result is null)
                {
                    // Per-partition long-poll budget: honour the caller's overall
                    // timeout. Without this, a Consume(timeout: 500ms) would still
                    // sit in a 5s long-poll per partition — N partitions × 5s on a
                    // drained topic blows past any test expectation.
                    var perPartitionWaitMs = Math.Max(1, (int)Math.Min(timeout.TotalMilliseconds, 5000));
                    result = await _client.Messaging.ReceiveAsync(topic, partition, offset, _options.FetchMaxBytes, perPartitionWaitMs, _options.IsolationLevel, cancellationToken);
                }
                _isConnected = true;
                _reconnectAttempts = 0;

                // Re-validate before every state write below: while the fetch (or the
                // adopted prefetch) was awaited, the heartbeat background task may have
                // run a rebalance that relocated or revoked this partition. A result
                // fetched for the old position must be discarded, never written back —
                // otherwise it would overwrite the rejoined position and re-serve stale
                // records (found in the review of #80 C2; the underlying
                // background-mutation model is tracked separately).
                if (!_offsets.TryGetValue((topic, partition), out var currentOffset) || currentOffset != offset)
                    continue;

                // Nothing for this consumer up to there: transaction markers, or records of aborted transactions.
                if (result.Messages.Count == 0 && result.NextOffset > offset)
                {
                    _offsets[(topic, partition)] = result.NextOffset;
                    continue;
                }

                // Nothing at the offset although the log goes on: retention deleted it, and reading goes on where the
                // log begins now. Or a running transaction holds back what follows, and the position stays.
                if (result.Messages.Count == 0 && result.HighWatermark > offset)
                {
                    var logStart = await _client.Messaging.GetEarliestOffsetAsync(topic, partition, cancellationToken);
                    // Same guard: the jump itself awaited — only relocate if nothing
                    // else moved the position meanwhile.
                    if (logStart > offset && _offsets.TryGetValue((topic, partition), out currentOffset) && currentOffset == offset)
                    {
                        _offsets[(topic, partition)] = logStart;
                        _decodedBuffers.Remove((topic, partition)); // offset relocated — drop stale buffer
                    }
                    continue;
                }

                if (result.Messages.Count > 0)
                {
                    // Find the first message at or after the requested offset
                    // (broker may return a batch that starts before the requested offset)
                    var firstIndex = result.Messages.FindIndex(m => m.Offset >= offset);
                    if (firstIndex < 0)
                    {
                        // Compaction removed the records from the requested offset to the end of their batch.
                        if (result.NextOffset > offset)
                            _offsets[(topic, partition)] = result.NextOffset;
                        continue;
                    }
                    var msg = result.Messages[firstIndex];
                    // Deserialize BEFORE advancing: if the deserializer throws, the
                    // position must not move, or auto-commit would commit an offset that
                    // was never delivered (silent loss). The next call retries this record.
                    var consumeResult = await BuildConsumeResultAsync(topic, partition, msg, cancellationToken).ConfigureAwait(false);
                    // The deserializer awaited — re-validate once more before writing.
                    if (!_offsets.TryGetValue((topic, partition), out currentOffset) || currentOffset != offset)
                        continue;
                    // Keep the rest of the decoded batch to serve on subsequent calls (#80).
                    _decodedBuffers[(topic, partition)] = (result.Messages, firstIndex + 1);
                    _offsets[(topic, partition)] = msg.Offset + 1;

                    // A fresh batch was adopted — arm the background fetch for the batch
                    // after it so the next boundary costs no round-trip (#80 C2).
                    StartPrefetch(topic, partition, result.Messages[^1].Offset + 1);

                    return consumeResult;
                }
            }
            catch (Exception ex) when (IsConnectionError(ex))
            {
                await HandleDisconnectionAsync(ex, cancellationToken);
                // After reconnect, retry the fetch
                return await ConsumeAsync(timeout, cancellationToken);
            }
        }

        // No messages available, wait a bit
        await Task.Delay(Math.Min(100, (int)timeout.TotalMilliseconds), cancellationToken);
        return null;
    }

    /// <summary>
    /// Arms the single-flight background prefetch for the batch starting at
    /// <paramref name="nextOffset"/> (#80 C2). No-op unless enabled, and never more
    /// than one in flight per partition.
    /// </summary>
    private void StartPrefetch(string topic, int partition, long nextOffset)
    {
        if (!_options.EnablePrefetch) return;
        if (_prefetches.ContainsKey((topic, partition))) return;

        _prefetches[(topic, partition)] = new PrefetchState(
            PrefetchAsync(_client, topic, partition, nextOffset, _options.FetchMaxBytes, _options.IsolationLevel, _prefetchCts.Token),
            nextOffset,
            _prefetchGeneration);
    }

    /// <summary>
    /// The background fetch behind <see cref="StartPrefetch"/>. Never long-polls
    /// (maxWaitMs: 0) so the latency behaviour at the partition end stays identical to
    /// the on-demand path, and swallows every error — a failed prefetch simply falls
    /// back to the synchronous fetch, which owns error handling and reconnect. Captures
    /// the client it was started with; after a reconnect the generation guard drops the
    /// result.
    /// </summary>
    private static async Task<ReceiveResult?> PrefetchAsync(
        SurgewaveNativeClient client, string topic, int partition, long offset, int maxBytes, IsolationLevel isolationLevel,
        CancellationToken cancellationToken)
    {
        try
        {
            return await client.Messaging.ReceiveAsync(
                topic, partition, offset, maxBytes, maxWaitMs: 0, isolationLevel, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            return null;
        }
    }

    /// <summary>
    /// Deserializes one already-decoded message into a <see cref="ConsumeResult{TKey, TValue}"/>.
    /// Shared by the buffered-serve and fetch-serve paths so both behave identically (#80).
    /// </summary>
    private async Task<ConsumeResult<TKey, TValue>> BuildConsumeResultAsync(
        string topic, int partition, ReceivedMessage msg, CancellationToken cancellationToken)
    {
        var keyValue = msg.Key is { Length: > 0 }
            ? await DeserializeKeyAsync(msg.Key, topic, cancellationToken).ConfigureAwait(false)
            : default;
        var valueValue = await DeserializeValueAsync(msg.Value, topic, cancellationToken).ConfigureAwait(false);

        return new ConsumeResult<TKey, TValue>
        {
            Topic = topic,
            Partition = partition,
            Offset = msg.Offset,
            Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(msg.Timestamp),
            Key = keyValue,
            Value = valueValue,
            Headers = msg.Headers
        };
    }

    private ValueTask<TKey> DeserializeKeyAsync(byte[] data, string topic, CancellationToken cancellationToken)
    {
        if (_options.AsyncKeyDeserializer != null)
            return _options.AsyncKeyDeserializer.DeserializeAsync(data, topic, cancellationToken);

        return new ValueTask<TKey>(_options.KeyDeserializer.Deserialize(data.AsSpan(), topic));
    }

    private ValueTask<TValue> DeserializeValueAsync(byte[] data, string topic, CancellationToken cancellationToken)
    {
        if (_options.AsyncValueDeserializer != null)
            return _options.AsyncValueDeserializer.DeserializeAsync(data, topic, cancellationToken);

        return new ValueTask<TValue>(_options.ValueDeserializer.Deserialize(data.AsSpan(), topic));
    }

    private static bool IsConnectionError(Exception ex)
    {
        return ex is System.Net.Sockets.SocketException
            || ex is System.IO.IOException
            || ex is InvalidOperationException ioe && ioe.Message.Contains("not connected");
    }

    private async Task HandleDisconnectionAsync(Exception ex, CancellationToken cancellationToken)
    {
        _isConnected = false;
        // Drop all decoded buffers: the connection broke and offsets may relocate on reconnect,
        // so nothing buffered from the old client should be served (#80).
        _decodedBuffers.Clear();
        // Same for prefetches: results fetched on the dead client must not adopt, and
        // their in-flight fetches must be cancelled before the client is disposed so no
        // orphaned task hangs on a never-completing pipelined response (#80 C2).
        _prefetches.Clear();
        _prefetchGeneration++;
        _prefetchCts.Cancel();
        _prefetchCts.Dispose();
        _prefetchCts = new CancellationTokenSource();
        Disconnected?.Invoke(this, new DisconnectedEventArgs(ex));

        if (!_options.EnableAutoReconnect)
        {
            throw ConnectionFailure($"Disconnected from broker at {_options.BootstrapServers}", ex);
        }

        // Attempt reconnection with exponential backoff
        while (_reconnectAttempts < _options.MaxReconnectAttempts)
        {
            _reconnectAttempts++;
            var delay = Math.Min(
                _options.ReconnectBackoffMs * (1 << Math.Min(_reconnectAttempts - 1, 10)),
                _options.ReconnectBackoffMaxMs);

            await Task.Delay(delay, cancellationToken);

            try
            {
                if (_options.TransportFactory is not null)
                {
                    await _client.DisposeAsync();
                    _client = CreateClient(_options);
                    await _client.ConnectAsync(cancellationToken);
                }
                else
                {
                    await _client.ReconnectAsync(cancellationToken);
                }

                lock (_connectLock)
                    _connect = Task.CompletedTask; // the new client is the connected one
                _isConnected = true;
                _reconnectAttempts = 0;
                Reconnected?.Invoke(this, EventArgs.Empty);
                return;
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                // Continue retry loop
            }
        }

        throw ConnectionFailure($"Failed to reconnect to broker at {_options.BootstrapServers} after {_reconnectAttempts} attempts", ex);
    }

    /// <summary>
    /// Seek to a specific offset.
    /// </summary>
    public void Seek(string topic, int partition, long offset)
    {
        _offsets[(topic, partition)] = offset;
        _decodedBuffers.Remove((topic, partition)); // offset moved — a stale buffer must not serve (#80)
        _prefetchGeneration++; // an in-flight prefetch for the old position must not adopt (#80 C2)
    }

    /// <summary>
    /// Commit offsets for all assigned partitions (for consumer groups).
    /// </summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.GroupId))
            throw new InvalidConfigurationException(nameof(_options.GroupId), null, "Offset commit requires a consumer group");

        if (_group is not { MemberId: { } memberId })
            throw new InvalidConfigurationException(nameof(MemberId), null, "Consumer has not joined a group. Use SubscribeAsync() first");

        foreach (var ((topic, partition), offset) in _offsets.ToList())
        {
            await _client.Groups.CommitOffsetAsync(
                _options.GroupId,
                memberId,
                _group.Generation,
                topic,
                partition,
                offset,
                cancellationToken);
        }
    }

    /// <summary>
    /// Commit offset for a specific partition.
    /// </summary>
    public async Task CommitAsync(string topic, int partition, long offset, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.GroupId))
            throw new InvalidConfigurationException(nameof(_options.GroupId), null, "Offset commit requires a consumer group");

        if (_group is not { MemberId: { } memberId })
            throw new InvalidConfigurationException(nameof(MemberId), null, "Consumer has not joined a group. Use SubscribeAsync() first");

        await _client.Groups.CommitOffsetAsync(
            _options.GroupId,
            memberId,
            _group.Generation,
            topic,
            partition,
            offset,
            cancellationToken);

        SetPositionFromCommit(topic, partition, offset);
    }

    /// <summary>
    /// Explicit commits also move the facade's position. When that actually relocates
    /// it, the decoded buffer and any in-flight prefetch are stale and must be
    /// invalidated exactly like Seek — the buffer cursor only skips forward, so a
    /// rewound position would otherwise be silently ignored.
    /// </summary>
    private void SetPositionFromCommit(string topic, int partition, long offset)
    {
        if (_offsets.TryGetValue((topic, partition), out var current) && current == offset)
            return;

        _offsets[(topic, partition)] = offset;
        _decodedBuffers.Remove((topic, partition));
        _prefetchGeneration++;
    }

    /// <inheritdoc />
    public Task CommitAsync(TopicPartitionOffset offset, CancellationToken cancellationToken = default)
        => CommitAsync(offset.Topic, offset.Partition, offset.Offset, cancellationToken);

    /// <inheritdoc />
    public Task CommitAsync(ConsumeResult<TKey, TValue> result, CancellationToken cancellationToken = default)
        => CommitAsync(result.Topic, result.Partition, result.Offset + 1, cancellationToken);

    /// <inheritdoc />
    public async Task CommitAsync(IEnumerable<TopicPartitionOffset> offsets, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.GroupId))
            throw new InvalidConfigurationException(nameof(_options.GroupId), null, "Offset commit requires a consumer group");

        if (_group is not { MemberId: { } memberId })
            throw new InvalidConfigurationException(nameof(MemberId), null, "Consumer has not joined a group. Use SubscribeAsync() first");

        // Batch commit - commit all offsets
        foreach (var offset in offsets)
        {
            await _client.Groups.CommitOffsetAsync(
                _options.GroupId,
                memberId,
                _group.Generation,
                offset.Topic,
                offset.Partition,
                offset.Offset,
                cancellationToken).ConfigureAwait(false);

            SetPositionFromCommit(offset.Topic, offset.Partition, offset.Offset);
        }
    }

    /// <summary>
    /// Commits the current positions if auto-commit is enabled and its interval has
    /// elapsed. Called from the consumer thread inside ConsumeAsync — like Kafka,
    /// auto-commit happens on poll, never from a timer task that would read the
    /// position dictionary from a second thread (#116).
    /// </summary>
    private async Task MaybeAutoCommitAsync(CancellationToken cancellationToken)
    {
        if (!_options.EnableAutoCommit || _group is not { MemberId: not null })
            return;
        if (_offsets.Count == 0)
            return;

        var now = Environment.TickCount64;
        if (now - _lastAutoCommitTicks < _options.AutoCommitIntervalMs)
            return;

        _lastAutoCommitTicks = now;
        try
        {
            await CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            // Best effort, same as the previous background loop: a failed auto-commit
            // must not break consumption; the next interval retries.
        }
    }

    /// <summary>
    /// Pause consumption from the specified partitions.
    /// </summary>
    public void Pause(params (string topic, int partition)[] partitions)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        foreach (var tp in partitions)
            _pausedPartitions.Add(tp);
    }

    /// <summary>
    /// Resume consumption from the specified partitions.
    /// </summary>
    public void Resume(params (string topic, int partition)[] partitions)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        foreach (var tp in partitions)
            _pausedPartitions.Remove(tp);
    }

    /// <summary>
    /// Get the current position (next offset to be fetched) for a partition.
    /// </summary>
    public long Position(string topic, int partition)
    {
        if (_offsets.TryGetValue((topic, partition), out var offset))
            return offset;

        throw new InvalidConfigurationException("Partition", (topic, partition), "Partition not assigned");
    }

    /// <summary>
    /// Get the lag for a specific partition (high watermark - current position).
    /// </summary>
    public async Task<long> GetLagAsync(string topic, int partition, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (!_offsets.TryGetValue((topic, partition), out var currentOffset))
            throw new InvalidConfigurationException("Partition", (topic, partition), "Partition not assigned");

        await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);
        var highWatermark = await _client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken);
        return Math.Max(0, highWatermark - currentOffset);
    }

    /// <summary>
    /// Get the lag for all assigned partitions.
    /// </summary>
    public async Task<Dictionary<(string topic, int partition), long>> GetAllLagAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);
        var result = new Dictionary<(string topic, int partition), long>();

        foreach (var ((topic, partition), currentOffset) in _offsets)
        {
            var highWatermark = await _client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken);
            result[(topic, partition)] = Math.Max(0, highWatermark - currentOffset);
        }

        return result;
    }

    /// <summary>
    /// Register a handler for a specific derived type.
    /// Use with polymorphic deserializers to dispatch messages based on their runtime type.
    /// </summary>
    /// <typeparam name="TDerived">The derived type to handle.</typeparam>
    /// <param name="handler">The async handler function.</param>
    /// <returns>This consumer for fluent chaining.</returns>
    public SurgewaveConsumer<TKey, TValue> OnMessage<TDerived>(
        Func<ConsumeResult<TKey, TDerived>, CancellationToken, Task> handler)
        where TDerived : TValue
    {
        _handlers[typeof(TDerived)] = async (result, ct) =>
        {
            if (result.Value is TDerived derivedValue)
            {
                var derivedResult = new ConsumeResult<TKey, TDerived>
                {
                    Topic = result.Topic,
                    Partition = result.Partition,
                    Offset = result.Offset,
                    Timestamp = result.Timestamp,
                    Key = result.Key,
                    Value = derivedValue
                };
                await handler(derivedResult, ct);
            }
        };
        return this;
    }

    /// <summary>
    /// Register a default handler for messages that don't match any specific type handler.
    /// </summary>
    /// <param name="handler">The async handler function.</param>
    /// <returns>This consumer for fluent chaining.</returns>
    public SurgewaveConsumer<TKey, TValue> OnMessage(
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler)
    {
        _defaultHandler = handler;
        return this;
    }

    /// <summary>
    /// Consume messages continuously and dispatch to registered handlers.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token to stop consuming.</param>
    /// <exception cref="InvalidConfigurationException">No handlers registered.</exception>
    public async Task ConsumeLoopAsync(CancellationToken cancellationToken = default)
    {
        if (_handlers.Count == 0 && _defaultHandler == null)
            throw new InvalidConfigurationException("Handlers", null, "No message handlers registered. Use OnMessage<T>() to register handlers");

        while (!cancellationToken.IsCancellationRequested)
        {
            var result = await ConsumeAsync(cancellationToken);
            if (result == null) continue;

            await DispatchToHandlerAsync(result, cancellationToken);
        }
    }

    /// <summary>
    /// Consume a single message and dispatch to the appropriate handler.
    /// </summary>
    /// <returns>True if a message was processed, false if no message was available.</returns>
    public async Task<bool> ConsumeAndDispatchAsync(CancellationToken cancellationToken = default)
    {
        var result = await ConsumeAsync(cancellationToken);
        if (result == null) return false;

        await DispatchToHandlerAsync(result, cancellationToken);
        return true;
    }

    private async Task DispatchToHandlerAsync(ConsumeResult<TKey, TValue> result, CancellationToken cancellationToken)
    {
        var valueType = result.Value?.GetType() ?? typeof(TValue);

        // Try to find a handler for the exact runtime type
        if (_handlers.TryGetValue(valueType, out var handler))
        {
            await handler(result, cancellationToken);
            return;
        }

        // Try base types in the hierarchy
        var baseType = valueType.BaseType;
        while (baseType != null && baseType != typeof(object))
        {
            if (_handlers.TryGetValue(baseType, out handler))
            {
                await handler(result, cancellationToken);
                return;
            }
            baseType = baseType.BaseType;
        }

        // Fall back to default handler
        if (_defaultHandler != null)
        {
            await _defaultHandler(result, cancellationToken);
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        // Cancel and orphan any in-flight prefetches; they swallow errors internally
        // and their results are never observed after this point. Cancelling matters:
        // an uncancelled prefetch awaiting a pipelined response would outlive the
        // disposed transport forever (#80 C2).
        _prefetches.Clear();
        _prefetchCts.Cancel();
        _prefetchCts.Dispose();

        await StopAssigningAsync().ConfigureAwait(false);
        _stopAssigning.Dispose();

        if (_group is not null)
        {
            await _group.DisposeAsync().ConfigureAwait(false);

            // The final auto-commit, like Kafka's close(): auto-commit is poll-driven, so without this the progress
            // since the last one would be lost (#116). Both are a courtesy, and a broker that does not answer ends
            // neither: what is not committed is consumed again, and the session of a member that did not say goodbye
            // runs out (#310).
            using var limit = new CancellationTokenSource(FarewellLimit);
            try
            {
                if (_options.EnableAutoCommit && _group is { MemberId: not null, Dropped: false } && _offsets.Count > 0)
                    await CommitAsync(limit.Token).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Leaving is still worth a try.
            }

            try
            {
                await _group.LeaveAsync(_client, limit.Token).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The session runs out.
            }
        }

        await _client.DisposeAsync();
    }
}
