using Kuestenlogik.Surgewave.Client.Abstractions;
using SurgewaveAutoOffsetReset = Kuestenlogik.Surgewave.Client.Consumer.AutoOffsetReset;

namespace Confluent.Kafka;

/// <summary>
/// Builder for creating Confluent.Kafka-compatible consumers.
/// </summary>
/// <typeparam name="TKey">The message key type.</typeparam>
/// <typeparam name="TValue">The message value type.</typeparam>
public sealed class ConsumerBuilder<TKey, TValue>
{
    private readonly ConsumerConfig _config;
    private IDeserializer<TKey>? _keyDeserializer;
    private IDeserializer<TValue>? _valueDeserializer;
    private Action<IConsumer<TKey, TValue>, Error>? _errorHandler;
    private Action<IConsumer<TKey, TValue>, LogMessage>? _logHandler;
    private Action<IConsumer<TKey, TValue>, string>? _statisticsHandler;
    private Action<IConsumer<TKey, TValue>, List<TopicPartition>>? _partitionsAssignedHandler;
    private Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>>? _partitionsRevokedHandler;
    private Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>>? _partitionsLostHandler;
    private Action<IConsumer<TKey, TValue>, CommittedOffsets>? _offsetsCommittedHandler;

    /// <summary>
    /// Creates a new ConsumerBuilder with the specified configuration.
    /// </summary>
    /// <param name="config">The consumer configuration.</param>
    public ConsumerBuilder(IEnumerable<KeyValuePair<string, string>> config)
    {
        _config = config as ConsumerConfig ?? new ConsumerConfig(config);
    }

    /// <summary>
    /// Set the key deserializer.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetKeyDeserializer(IDeserializer<TKey> deserializer)
    {
        _keyDeserializer = deserializer;
        return this;
    }

    /// <summary>
    /// Set the value deserializer.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetValueDeserializer(IDeserializer<TValue> deserializer)
    {
        _valueDeserializer = deserializer;
        return this;
    }

    /// <summary>
    /// Set the error handler callback.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetErrorHandler(Action<IConsumer<TKey, TValue>, Error> errorHandler)
    {
        _errorHandler = errorHandler;
        return this;
    }

    /// <summary>
    /// Set the log handler callback.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetLogHandler(Action<IConsumer<TKey, TValue>, LogMessage> logHandler)
    {
        _logHandler = logHandler;
        return this;
    }

    /// <summary>
    /// Set the statistics handler callback.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetStatisticsHandler(Action<IConsumer<TKey, TValue>, string> statisticsHandler)
    {
        _statisticsHandler = statisticsHandler;
        return this;
    }

    /// <summary>
    /// Set the partitions assigned handler.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetPartitionsAssignedHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartition>> handler)
    {
        _partitionsAssignedHandler = handler;
        return this;
    }

    /// <summary>
    /// Set the partitions revoked handler.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetPartitionsRevokedHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> handler)
    {
        _partitionsRevokedHandler = handler;
        return this;
    }

    /// <summary>
    /// Set the partitions lost handler.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetPartitionsLostHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> handler)
    {
        _partitionsLostHandler = handler;
        return this;
    }

    /// <summary>
    /// Set the offsets committed handler.
    /// </summary>
    public ConsumerBuilder<TKey, TValue> SetOffsetsCommittedHandler(
        Action<IConsumer<TKey, TValue>, CommittedOffsets> handler)
    {
        _offsetsCommittedHandler = handler;
        return this;
    }

    /// <summary>
    /// Build the consumer. It connects when it is first asked for a message.
    /// </summary>
    /// <returns>A new consumer instance.</returns>
    public IConsumer<TKey, TValue> Build()
    {
        void Configure(ConsumerOptions<byte[], byte[]> options)
        {
            if (_config.GroupId is not null)
                options.GroupId = _config.GroupId;

            if (_config.AutoOffsetReset.HasValue)
            {
                options.AutoOffsetReset = _config.AutoOffsetReset.Value switch
                {
                    AutoOffsetReset.Earliest => SurgewaveAutoOffsetReset.Earliest,
                    AutoOffsetReset.Latest => SurgewaveAutoOffsetReset.Latest,
                    _ => SurgewaveAutoOffsetReset.Latest
                };
            }

            if (_config.EnableAutoCommit.HasValue)
                options.EnableAutoCommit = _config.EnableAutoCommit.Value;

            if (_config.AutoCommitIntervalMs.HasValue)
                options.AutoCommitIntervalMs = _config.AutoCommitIntervalMs.Value;

            if (_config.MaxPollIntervalMs.HasValue)
                options.MaxPollIntervalMs = _config.MaxPollIntervalMs.Value;

            if (_config.SessionTimeoutMs.HasValue)
                options.SessionTimeoutMs = _config.SessionTimeoutMs.Value;

            if (_config.IsolationLevel.HasValue)
            {
                options.IsolationLevel = _config.IsolationLevel.Value switch
                {
                    IsolationLevel.ReadCommitted => Kuestenlogik.Surgewave.Client.Consumer.IsolationLevel.ReadCommitted,
                    IsolationLevel.ReadUncommitted => Kuestenlogik.Surgewave.Client.Consumer.IsolationLevel.ReadUncommitted,
                    _ => Kuestenlogik.Surgewave.Client.Consumer.IsolationLevel.ReadUncommitted
                };
            }
        }

        // Create wrapper with handlers that capture the consumer reference
        IConsumer<TKey, TValue>? consumer = null;

        Action<Error>? errorHandler = _errorHandler is not null
            ? e => _errorHandler(consumer!, e)
            : null;

        Action<LogMessage>? logHandler = _logHandler is not null
            ? m => _logHandler(consumer!, m)
            : null;

        Action<string>? statisticsHandler = _statisticsHandler is not null
            ? s => _statisticsHandler(consumer!, s)
            : null;

        Action<IEnumerable<TopicPartition>>? partitionsAssignedHandler = _partitionsAssignedHandler is not null
            ? p => _partitionsAssignedHandler(consumer!, p.ToList())
            : null;

        Action<IEnumerable<TopicPartitionOffset>>? partitionsRevokedHandler = _partitionsRevokedHandler is not null
            ? p => _partitionsRevokedHandler(consumer!, p.ToList())
            : null;

        // Without a handler of its own a loss is a revocation, as in Confluent.Kafka.
        Action<IEnumerable<TopicPartitionOffset>>? partitionsLostHandler = _partitionsLostHandler is not null
            ? p => _partitionsLostHandler(consumer!, p.ToList())
            : partitionsRevokedHandler;

        Action<CommittedOffsets>? offsetsCommittedHandler = _offsetsCommittedHandler is not null
            ? o => _offsetsCommittedHandler(consumer!, o)
            : null;

        consumer = new Consumer<TKey, TValue>(
            _config,
            Configure,
            _keyDeserializer,
            _valueDeserializer,
            _config.GroupId,
            errorHandler,
            logHandler,
            statisticsHandler,
            partitionsAssignedHandler,
            partitionsRevokedHandler,
            partitionsLostHandler,
            offsetsCommittedHandler);

        return consumer;
    }
}
