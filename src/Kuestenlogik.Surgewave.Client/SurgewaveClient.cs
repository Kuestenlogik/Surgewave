using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Client.Serialization;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Surgewave Native protocol client implementation.
/// Creates producers and consumers that use the high-performance Surgewave Native protocol.
/// </summary>
public sealed class SurgewaveClient : ISurgewaveClient, INativeClientSource
{
    private readonly string _bootstrapServers;
    private readonly string? _clientId;
    private readonly SurgewaveTransportType _transport;
    private readonly TimeSpan _connectTimeout;
    private readonly SaslOptions? _sasl;
    private SurgewaveNativeClient? _nativeClient;
    private bool _disposed;

    /// <inheritdoc />
    public ProtocolType Protocol => ProtocolType.SurgewaveNative;

    /// <inheritdoc />
    public string BootstrapServers => _bootstrapServers;

    /// <inheritdoc />
    public bool IsConnected => _nativeClient?.IsConnected ?? false;

    /// <inheritdoc />
    public string? ClientId => _clientId;

    /// <summary>
    /// Gets the underlying native client for advanced operations like transactions.
    /// Returns null if not yet connected.
    /// </summary>
    public SurgewaveNativeClient? NativeClient => _nativeClient;

    internal SurgewaveClient(string bootstrapServers, string? clientId, SurgewaveTransportType transport, TimeSpan? connectTimeout = null, SaslOptions? sasl = null)
    {
        _bootstrapServers = bootstrapServers;
        _clientId = clientId;
        _transport = transport;
        _sasl = sasl;
        _connectTimeout = connectTimeout ?? SurgewaveConnectionManager.DefaultConnectTimeout;
    }

    /// <inheritdoc />
    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await Native().ConnectAsync(cancellationToken);
    }

    /// <inheritdoc cref="SurgewaveNativeClient.DetectAsync"/>
    internal Task DetectAsync(TimeSpan patience, CancellationToken cancellationToken)
        => Native().DetectAsync(patience, cancellationToken);

    private SurgewaveNativeClient Native()
        => _nativeClient ??= new SurgewaveNativeClient(_bootstrapServers, _transport)
        {
            ConnectTimeout = _connectTimeout,
            AutoReconnect = true,
            Sasl = _sasl
        };

    /// <inheritdoc />
    public IProducer<TKey, TValue> CreateProducer<TKey, TValue>(
        Action<ProducerOptions<TKey, TValue>>? configure = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var options = new ProducerOptions<TKey, TValue>();
        configure?.Invoke(options);

        return new SurgewaveProducer<TKey, TValue>(producerOpts =>
        {
            producerOpts.BootstrapServers = _bootstrapServers;
            producerOpts.ClientId = _clientId;
            producerOpts.Transport = _transport;
            producerOpts.Sasl = _sasl;
            producerOpts.BatchSize = options.BatchSize;
            producerOpts.LingerMs = options.LingerMs;
            producerOpts.RequestTimeoutMs = options.RequestTimeoutMs;
            producerOpts.RequiredAcks = options.RequiredAcks;
            producerOpts.ConnectTimeoutMs = (int)_connectTimeout.TotalMilliseconds;

            if (options.KeySerializer != null)
                producerOpts.KeySerializer = options.KeySerializer;
            if (options.ValueSerializer != null)
                producerOpts.ValueSerializer = options.ValueSerializer;
        });
    }

    /// <inheritdoc />
    public IConsumer<TKey, TValue> CreateConsumer<TKey, TValue>(
        Action<ConsumerOptions<TKey, TValue>>? configure = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var options = new ConsumerOptions<TKey, TValue>();
        configure?.Invoke(options);

        return new SurgewaveConsumer<TKey, TValue>(consumerOpts =>
        {
            consumerOpts.BootstrapServers = _bootstrapServers;
            consumerOpts.ClientId = _clientId;
            consumerOpts.Transport = _transport;
            consumerOpts.Sasl = _sasl;
            consumerOpts.GroupId = options.GroupId;
            consumerOpts.AutoOffsetReset = options.AutoOffsetReset;
            consumerOpts.EnableAutoCommit = options.EnableAutoCommit;
            consumerOpts.AutoCommitIntervalMs = options.AutoCommitIntervalMs;
            consumerOpts.MaxPollIntervalMs = options.MaxPollIntervalMs;
            consumerOpts.SessionTimeoutMs = options.SessionTimeoutMs;
            consumerOpts.IsolationLevel = options.IsolationLevel;
            consumerOpts.ConnectTimeoutMs = (int)_connectTimeout.TotalMilliseconds;
            consumerOpts.TopicDiscoveryTimeoutMs = options.TopicDiscoveryTimeoutMs;

            if (options.KeyDeserializer != null)
                consumerOpts.KeyDeserializer = options.KeyDeserializer;
            if (options.ValueDeserializer != null)
                consumerOpts.ValueDeserializer = options.ValueDeserializer;
        });
    }

    /// <summary>
    /// Create a client builder for configuring and building a Surgewave client.
    /// </summary>
    /// <param name="bootstrapServers">The bootstrap servers (host:port), separated by commas.</param>
    /// <returns>A client builder.</returns>
    public static SurgewaveClientBuilder Create(string bootstrapServers)
        => new(bootstrapServers);

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (_nativeClient != null)
        {
            await _nativeClient.DisposeAsync();
        }
    }
}
