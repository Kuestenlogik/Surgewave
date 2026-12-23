using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Operations.Performance;
using Kuestenlogik.Surgewave.Client.Serialization;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// A strongly-typed Surgewave producer.
/// </summary>
/// <typeparam name="TKey">The key type.</typeparam>
/// <typeparam name="TValue">The value type.</typeparam>
/// <example>
/// <code>
/// // Simple string producer
/// await using var producer = new SurgewaveProducer&lt;string, string&gt;(options =>
/// {
///     options.BootstrapServers = "localhost:9092";
/// });
/// await producer.ProduceAsync("my-topic", "key", "value");
///
/// // JSON producer
/// await using var producer = new SurgewaveProducer&lt;string, Order&gt;(options =>
/// {
///     options.BootstrapServers = "localhost:9092";
///     options.ValueSerializer = Serializers.Json&lt;Order&gt;();
/// });
/// await producer.ProduceAsync("orders", "order-1", new Order { Id = 1 });
/// </code>
/// </example>
public sealed class SurgewaveProducer<TKey, TValue> : IProducer<TKey, TValue>
{
    private readonly SurgewaveProducerOptions<TKey, TValue> _options;
    private readonly SurgewaveNativeClient _client;
    // Lazily-created auto-batching producers, one per (topic, partition). Only populated when
    // EnableBatching is set; Lazy guarantees a single batcher (and its background loop) per key
    // even under concurrent ProduceAsync. Empty in the default (direct-send) configuration.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string Topic, int Partition), Lazy<SurgewaveBatchingProducer>> _batchers = new();
    private bool _disposed;

    // The connection, made once: by CreateAsync up front, or by the first send for a producer built with a
    // constructor. A failed attempt is dropped so the next send tries again.
    private readonly Lock _connectLock = new();
    private Task? _connect;

    /// <inheritdoc />
    public ProtocolType Protocol => ProtocolType.SurgewaveNative;

    /// <summary>
    /// Creates a new producer with configuration. It connects on the first send, so the constructor never waits
    /// on the network; <c>CreateAsync</c> connects up front and reports an unreachable broker there.
    /// </summary>
    public SurgewaveProducer(Action<SurgewaveProducerOptions<TKey, TValue>> configure)
    {
        _options = new SurgewaveProducerOptions<TKey, TValue>();
        configure(_options);
        _options.Validate();

        _client = CreateClient(_options);
    }

    /// <summary>
    /// Creates a new producer with an options object. It connects on the first send, so the constructor never
    /// waits on the network; <c>CreateAsync</c> connects up front and reports an unreachable broker there.
    /// </summary>
    public SurgewaveProducer(SurgewaveProducerOptions<TKey, TValue> options)
    {
        _options = options;
        _options.Validate();

        _client = CreateClient(_options);
    }

    private static SurgewaveNativeClient CreateClient(SurgewaveProducerOptions<TKey, TValue> options, ILogger? logger = null)
        => new(options.BootstrapServers!, options.Transport, logger: logger)
        {
            ConnectTimeout = TimeSpan.FromMilliseconds(options.ConnectTimeoutMs),
            ResponseTimeout = TimeSpan.FromMilliseconds(options.ResponseTimeoutMs),
            AutoReconnect = options.EnableAutoReconnect,
            RequiredAcks = options.RequiredAcks,
            Sasl = options.Sasl
        };

    private SurgewaveProducer(SurgewaveProducerOptions<TKey, TValue> options, SurgewaveNativeClient client)
    {
        _options = options;
        _client = client;
        _connect = Task.CompletedTask; // CreateAsync connected it
    }

    /// <summary>
    /// Connects on first use. Concurrent first sends share one attempt; each waits only as long as its own token
    /// allows, without cancelling the attempt for the others.
    /// </summary>
    private Task EnsureConnectedAsync(CancellationToken cancellationToken)
    {
        Task connect;
        lock (_connectLock)
        {
            if (_connect is null || _connect.IsFaulted || _connect.IsCanceled)
                _connect = _client.ConnectAsync(CancellationToken.None);
            connect = _connect;
        }
        return connect.IsCompletedSuccessfully ? Task.CompletedTask : connect.WaitAsync(cancellationToken);
    }

    /// <summary>
    /// Creates a new producer asynchronously (preferred over constructor in async contexts).
    /// </summary>
#pragma warning disable CA2000 // Client ownership transfers to returned producer
    public static async Task<SurgewaveProducer<TKey, TValue>> CreateAsync(
        Action<SurgewaveProducerOptions<TKey, TValue>> configure,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var options = new SurgewaveProducerOptions<TKey, TValue>();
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

        return new SurgewaveProducer<TKey, TValue>(options, client);
    }

    /// <summary>
    /// Creates a new producer asynchronously (preferred over constructor in async contexts).
    /// </summary>
    public static async Task<SurgewaveProducer<TKey, TValue>> CreateAsync(
        SurgewaveProducerOptions<TKey, TValue> options,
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

        return new SurgewaveProducer<TKey, TValue>(options, client);
    }
#pragma warning restore CA2000

    // Resolve (creating on first use) the batcher for a topic/partition. maxInFlight:1 keeps a
    // single request per partition in flight so batches reach the broker in produce order —
    // preserving the per-partition ordering the direct path gives, while still coalescing many
    // messages into one request.
    private SurgewaveBatchingProducer GetBatcher(string topic, int partition)
        => _batchers.GetOrAdd((topic, partition), static (k, o) => new Lazy<SurgewaveBatchingProducer>(
            () => new SurgewaveBatchingProducer(
                o.client,
                k.Topic,
                k.Partition,
                maxBatchSize: o.options.BatchSize,
                lingerTime: TimeSpan.FromMilliseconds(o.options.LingerMs),
                maxInFlight: 1)),
            (client: _client, options: _options)).Value;

    /// <inheritdoc />
    public Task<ProduceResult> ProduceAsync(
        string topic,
        TKey? key,
        TValue value,
        CancellationToken cancellationToken = default)
        => ProduceAsync(topic, key, value, null, cancellationToken);

    /// <inheritdoc />
    public async Task<ProduceResult> ProduceAsync(
        string topic,
        TKey? key,
        TValue value,
        IReadOnlyDictionary<string, byte[]>? headers,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);
            var keyBytes = await SerializeKeyAsync(key, topic, cancellationToken).ConfigureAwait(false);
            var valueBytes = await SerializeValueAsync(value, topic, cancellationToken).ConfigureAwait(false)
                ?? throw new ArgumentNullException(nameof(value), "Value cannot serialize to null");

            // Partition 0 preserves today's no-key-hash behavior for the keyed overload.
            // When batching is enabled, coalesce through the per-partition batcher (offset/acks/
            // ordering preserved); otherwise send directly — byte-identical to
            // Send(topic).ToPartition(0)...ExecuteAsync, minus a per-call SendBuilder alloc (#80).
            var offset = _options.EnableBatching
                ? await GetBatcher(topic, 0)
                    .ProduceAndWaitAsync(keyBytes, valueBytes, headers, cancellationToken)
                    .ConfigureAwait(false)
                : await _client.Messaging
                    .SendAsync(topic, 0, keyBytes, valueBytes, headers, cancellationToken)
                    .ConfigureAwait(false);

            var result = new ProduceResult
            {
                Topic = topic,
                Partition = 0,
                Offset = offset,
                Timestamp = DateTimeOffset.UtcNow
            };

            _options.DeliveryHandler?.Invoke(DeliveryReport<TKey, TValue>.Success(result, key, value, headers));

            return result;
        }
        catch (Exception ex)
        {
            _options.DeliveryHandler?.Invoke(DeliveryReport<TKey, TValue>.Failed(topic, key, value, ex, headers));
            throw;
        }
    }

    /// <inheritdoc />
    public Task<ProduceResult> ProduceAsync(
        string topic,
        int partition,
        TKey? key,
        TValue value,
        CancellationToken cancellationToken = default)
        => ProduceAsync(topic, partition, key, value, null, cancellationToken);

    /// <inheritdoc />
    public async Task<ProduceResult> ProduceAsync(
        string topic,
        int partition,
        TKey? key,
        TValue value,
        IReadOnlyDictionary<string, byte[]>? headers,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            await EnsureConnectedAsync(cancellationToken).ConfigureAwait(false);
            var keyBytes = await SerializeKeyAsync(key, topic, cancellationToken).ConfigureAwait(false);
            var valueBytes = await SerializeValueAsync(value, topic, cancellationToken).ConfigureAwait(false)
                ?? throw new ArgumentNullException(nameof(value), "Value cannot serialize to null");

            // See the keyed overload: batch through the per-partition batcher when enabled,
            // otherwise send directly (byte-identical minus the SendBuilder alloc, #80).
            var offset = _options.EnableBatching
                ? await GetBatcher(topic, partition)
                    .ProduceAndWaitAsync(keyBytes, valueBytes, headers, cancellationToken)
                    .ConfigureAwait(false)
                : await _client.Messaging
                    .SendAsync(topic, partition, keyBytes, valueBytes, headers, cancellationToken)
                    .ConfigureAwait(false);

            var result = new ProduceResult
            {
                Topic = topic,
                Partition = partition,
                Offset = offset,
                Timestamp = DateTimeOffset.UtcNow
            };

            _options.DeliveryHandler?.Invoke(DeliveryReport<TKey, TValue>.Success(result, key, value, headers));

            return result;
        }
        catch (Exception ex)
        {
            _options.DeliveryHandler?.Invoke(DeliveryReport<TKey, TValue>.Failed(topic, key, value, ex, headers));
            throw;
        }
    }

    private ValueTask<byte[]?> SerializeKeyAsync(TKey? key, string topic, CancellationToken cancellationToken)
    {
        if (_options.AsyncKeySerializer != null)
            return _options.AsyncKeySerializer.SerializeAsync(key, topic, cancellationToken);

        return new ValueTask<byte[]?>(_options.KeySerializer.Serialize(key, topic));
    }

    private ValueTask<byte[]?> SerializeValueAsync(TValue value, string topic, CancellationToken cancellationToken)
    {
        if (_options.AsyncValueSerializer != null)
            return _options.AsyncValueSerializer.SerializeAsync(value, topic, cancellationToken);

        return new ValueTask<byte[]?>(_options.ValueSerializer.Serialize(value, topic));
    }

    /// <summary>
    /// Flush any pending messages.
    /// </summary>
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        // Direct-send mode buffers nothing (every ProduceAsync already awaited persistence);
        // with batching enabled, drain every per-partition batcher.
        foreach (var batcher in _batchers.Values)
            await batcher.Value.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Flushes pending messages and releases all resources.</summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        // Dispose drains each batcher (sends the remaining batch, awaits in-flight) before the
        // client connection is torn down.
        foreach (var batcher in _batchers.Values)
            await batcher.Value.DisposeAsync().ConfigureAwait(false);
        _batchers.Clear();

        await _client.DisposeAsync();
    }
}

/// <summary>
/// Configuration options for SurgewaveProducer.
/// </summary>
public sealed class SurgewaveProducerOptions<TKey, TValue>
{
    /// <summary>
    /// Bootstrap servers (host:port). Required.
    /// </summary>
    public string? BootstrapServers { get; set; }

    /// <summary>
    /// Client ID for identification.
    /// </summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// Key serializer. Defaults based on type.
    /// </summary>
    public ISerializer<TKey> KeySerializer { get; set; } = GetDefaultSerializer<TKey>();

    /// <summary>
    /// Value serializer. Defaults based on type.
    /// </summary>
    public ISerializer<TValue> ValueSerializer { get; set; } = GetDefaultSerializer<TValue>();

    /// <summary>
    /// Async key serializer for schema registry integration. Takes precedence over KeySerializer if set.
    /// </summary>
    public IAsyncSerializer<TKey>? AsyncKeySerializer { get; set; }

    /// <summary>
    /// Async value serializer for schema registry integration. Takes precedence over ValueSerializer if set.
    /// </summary>
    public IAsyncSerializer<TValue>? AsyncValueSerializer { get; set; }

    /// <summary>
    /// When enabled, <see cref="SurgewaveProducer{TKey, TValue}.ProduceAsync(string, TKey, TValue, CancellationToken)"/>
    /// routes through an auto-batching producer (one per topic/partition) instead of sending one
    /// broker request per message — trading up to <see cref="LingerMs"/> of latency for far higher
    /// throughput under concurrent producers. Per-message offsets, acks and per-partition ordering
    /// are preserved (ordering via a single in-flight request per partition). Default: false, which
    /// keeps the direct one-request-per-message behavior unchanged.
    /// </summary>
    public bool EnableBatching { get; set; }

    /// <summary>
    /// Batch size for batching producer.
    /// </summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// Linger time in milliseconds.
    /// </summary>
    public int LingerMs { get; set; } = 5;

    /// <summary>
    /// Request timeout in milliseconds.
    /// </summary>
    public int RequestTimeoutMs { get; set; } = 30000;

    /// <inheritdoc cref="SurgewaveNativeClient.RequiredAcks"/>
    public short RequiredAcks { get; set; } = 1;

    /// <summary>
    /// The user to sign in as, where the broker takes requests of its users only. Default: none.
    /// </summary>
    public Security.SaslOptions? Sasl { get; set; }

    /// <summary>
    /// How long to try for a connection in milliseconds, over all attempts and brokers, before giving up with a
    /// <see cref="BrokerUnreachableException"/>. Default: 60000ms (1 minute).
    /// </summary>
    public int ConnectTimeoutMs { get; set; } = 60000;

    /// <summary>
    /// How long the broker may stay silent, in milliseconds, while a send waits for its answer, before the connection
    /// counts as lost and the send fails. Default: 120000ms (2 minutes).
    /// </summary>
    public int ResponseTimeoutMs { get; set; } = 120000;

    /// <summary>
    /// Connect again on the first send after the connection was lost, to the next broker of the list. The sends that
    /// were waiting when it went fail: whether the broker has written them is not known.
    /// Default: true.
    /// </summary>
    public bool EnableAutoReconnect { get; set; } = true;

    /// <summary>
    /// Transport type to use for connecting to the broker.
    /// Auto (default) uses SharedMemory for local brokers, TCP for remote.
    /// </summary>
    public SurgewaveTransportType Transport { get; set; } = SurgewaveTransportType.Auto;

    /// <summary>
    /// Callback invoked when a message delivery completes (success or failure).
    /// </summary>
    public DeliveryHandler<TKey, TValue>? DeliveryHandler { get; set; }

    internal void Validate()
    {
        Validation.Guard.ValidBootstrapServers(BootstrapServers);
        Validation.Guard.ValidClientId(ClientId);
        Validation.Guard.GreaterThan(BatchSize, 0);
        Validation.Guard.GreaterThanOrEqual(LingerMs, 0);
        Validation.Guard.ValidTimeoutMs(RequestTimeoutMs);
        Validation.Guard.ValidTimeoutMs(ConnectTimeoutMs, maxTimeoutMs: 3600000);
        Validation.Guard.ValidTimeoutMs(ResponseTimeoutMs, maxTimeoutMs: 3600000);
    }

    private static ISerializer<T> GetDefaultSerializer<T>()
    {
        var type = typeof(T);

        if (type == typeof(string))
            return (ISerializer<T>)(object)Serializers.String;
        if (type == typeof(byte[]))
            return (ISerializer<T>)(object)Serializers.ByteArray;
        if (type == typeof(int))
            return (ISerializer<T>)(object)Serializers.Int32;
        if (type == typeof(long))
            return (ISerializer<T>)(object)Serializers.Int64;
        if (type == typeof(Guid))
            return (ISerializer<T>)(object)Serializers.Guid;
        if (type == typeof(Null))
            return (ISerializer<T>)(object)Serializers.Null;

        // Default to JSON for complex types
        return Serializers.Json<T>();
    }
}
