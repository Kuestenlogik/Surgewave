using System.Diagnostics;
using System.Threading.Channels;
using Confluent.Kafka.Internal;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using SurgewaveProducer = Kuestenlogik.Surgewave.Client.Abstractions.IProducer<byte[], byte[]>;

namespace Confluent.Kafka;

/// <summary>
/// A Confluent.Kafka-compatible producer that wraps Surgewave.Client.
/// </summary>
/// <typeparam name="TKey">The message key type.</typeparam>
/// <typeparam name="TValue">The message value type.</typeparam>
internal sealed class Producer<TKey, TValue> : IProducer<TKey, TValue>
{
    private readonly Connection _connection;
    private readonly Action<ProducerOptions<byte[], byte[]>> _configure;
    private readonly Lock _producerGate = new();
    private SurgewaveProducer? _surgewaveProducer;

    // What Produce() took and has not reported yet. One task sends them, in the order they came in.
    private readonly Channel<Outgoing> _outgoing = Channel.CreateUnbounded<Outgoing>(new() { SingleReader = true });

    // And what has been sent, for another one that reports it, in the same order.
    private readonly Channel<(Outgoing Outgoing, Task<DeliveryResult<TKey, TValue>> Sent)> _sent =
        Channel.CreateUnbounded<(Outgoing, Task<DeliveryResult<TKey, TValue>>)>(new() { SingleReader = true });
    private readonly object _outstandingGate = new();
    private int _outstanding;
    private Task? _sending;

    private sealed record Outgoing(
        TopicPartition Target,
        Message<TKey, TValue> Message,
        byte[]? Key,
        byte[]? Value,
        Action<DeliveryReport<TKey, TValue>>? Handler,
        long Taken);

    private readonly ISerializer<TKey>? _keySerializer;
    private readonly ISerializer<TValue>? _valueSerializer;
    private readonly Action<Error>? _errorHandler;
    private readonly Action<LogMessage>? _logHandler;
    private readonly Action<string>? _statisticsHandler;
    private bool _disposed;

    internal Producer(
        ClientConfig config,
        Action<ProducerOptions<byte[], byte[]>> configure,
        ISerializer<TKey>? keySerializer,
        ISerializer<TValue>? valueSerializer,
        Action<Error>? errorHandler,
        Action<LogMessage>? logHandler,
        Action<string>? statisticsHandler)
    {
        _connection = new Connection(config);
        _configure = configure;
        _keySerializer = keySerializer;
        _valueSerializer = valueSerializer;
        _errorHandler = errorHandler;
        _logHandler = logHandler;
        _statisticsHandler = statisticsHandler;
        Name = $"surgewave-producer-{Guid.NewGuid():N}";
    }

    /// <inheritdoc/>
    public string Name { get; }

    /// <inheritdoc/>
    public Task<DeliveryResult<TKey, TValue>> ProduceAsync(
        string topic,
        Message<TKey, TValue> message,
        CancellationToken cancellationToken = default)
        => ProduceAsync(new TopicPartition(topic, Partition.Any), message, cancellationToken);

    /// <inheritdoc/>
    public Task<DeliveryResult<TKey, TValue>> ProduceAsync(
        TopicPartition topicPartition,
        Message<TKey, TValue> message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var keyBytes = SerializeKey(message.Key, topicPartition.Topic);
        var valueBytes = SerializeValue(message.Value, topicPartition.Topic);

        return SendAsync(topicPartition, message, keyBytes, valueBytes, cancellationToken);
    }

    private async Task<SurgewaveProducer> ProducerAsync(CancellationToken cancellationToken)
    {
        if (_surgewaveProducer is { } producer)
            return producer;

        var client = await _connection.ClientAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        lock (_producerGate)
            return _surgewaveProducer ??= client.CreateProducer(_configure);
    }

    private async Task<DeliveryResult<TKey, TValue>> SendAsync(
        TopicPartition topicPartition,
        Message<TKey, TValue> message,
        byte[]? keyBytes,
        byte[]? valueBytes,
        CancellationToken cancellationToken)
    {
        try
        {
            var headers = message.Headers?.ToDictionary();
            var producer = await ProducerAsync(cancellationToken).ConfigureAwait(false);
            var result = topicPartition.Partition == Partition.Any
                ? await producer.ProduceAsync(
                    topicPartition.Topic, keyBytes, valueBytes ?? [], headers, cancellationToken).ConfigureAwait(false)
                : await producer.ProduceAsync(
                    topicPartition.Topic, topicPartition.Partition.Value, keyBytes, valueBytes ?? [], headers, cancellationToken)
                    .ConfigureAwait(false);

            return CreateDeliveryResult(result, message);
        }
        catch (Exception ex)
        {
            var error = Connection.ToError(ex);
            _errorHandler?.Invoke(error);
            throw NotDelivered(topicPartition, message, error);
        }
    }

    private static ProduceException<TKey, TValue> NotDelivered(TopicPartition target, Message<TKey, TValue> message, Error error)
        => new(error, new DeliveryResult<TKey, TValue>
        {
            Topic = target.Topic,
            Partition = target.Partition,
            Error = error,
            Message = message,
            Status = PersistenceStatus.NotPersisted
        });

    /// <inheritdoc/>
    public void Produce(
        string topic,
        Message<TKey, TValue> message,
        Action<DeliveryReport<TKey, TValue>>? deliveryHandler = null)
        => Produce(new TopicPartition(topic, Partition.Any), message, deliveryHandler);

    /// <inheritdoc/>
    public void Produce(
        TopicPartition topicPartition,
        Message<TKey, TValue> message,
        Action<DeliveryReport<TKey, TValue>>? deliveryHandler = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var outgoing = new Outgoing(
            topicPartition, message, SerializeKey(message.Key, topicPartition.Topic),
            SerializeValue(message.Value, topicPartition.Topic), deliveryHandler, Stopwatch.GetTimestamp());

        lock (_outstandingGate)
        {
            _outstanding++;
            _sending ??= Task.WhenAll(Task.Run(SendOutgoingAsync), Task.Run(ReportSentAsync));
        }
        _outgoing.Writer.TryWrite(outgoing);
    }

    private async Task SendOutgoingAsync()
    {
        var connected = false;
        Exception? failure = null;
        var failedAt = 0L;

        await foreach (var outgoing in _outgoing.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            // Messages that waited for the same broker need not each find out by themselves that it is not there.
            if (failure is not null && outgoing.Taken <= failedAt)
            {
                _sent.Writer.TryWrite((outgoing, Task.FromException<DeliveryResult<TKey, TValue>>(failure)));
                continue;
            }

            var sent = SendAsync(outgoing.Target, outgoing.Message, outgoing.Key, outgoing.Value, CancellationToken.None);
            if (!connected)
            {
                // Once there is a connection a message is on its way when the call returns, and the next one is behind it.
                await ((Task)sent).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                connected = sent.IsCompletedSuccessfully;
                failure = sent.Exception?.InnerException;
                failedAt = Stopwatch.GetTimestamp();
            }
            _sent.Writer.TryWrite((outgoing, sent));
        }
        _sent.Writer.Complete();
    }

    private async Task ReportSentAsync()
    {
        await foreach (var (outgoing, sent) in _sent.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            DeliveryResult<TKey, TValue>? result = null;
            Exception? failure = null;
            try
            {
                result = await sent.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failure = ex;
            }
            Report(outgoing, result, failure);
        }
    }

    private void Report(Outgoing outgoing, DeliveryResult<TKey, TValue>? result, Exception? failure)
    {
        try
        {
            outgoing.Handler?.Invoke(new DeliveryReport<TKey, TValue>
            {
                Topic = outgoing.Target.Topic,
                Partition = result?.Partition ?? outgoing.Target.Partition,
                Offset = result?.Offset ?? Offset.Unset,
                Timestamp = result?.Timestamp ?? default,
                Message = outgoing.Message,
                Error = failure is null ? Error.NoError : (failure as KafkaException)?.Error ?? Connection.ToError(failure),
                Status = result?.Status ?? PersistenceStatus.NotPersisted
            });
        }
        catch (Exception ex)
        {
            _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Error, "", $"A delivery handler failed: {ex.Message}"));
        }
        finally
        {
            lock (_outstandingGate)
            {
                _outstanding--;
                Monitor.PulseAll(_outstandingGate);
            }
        }
    }

    /// <inheritdoc/>
    public int Flush(TimeSpan timeout)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        using var cts = new CancellationTokenSource(timeout);
        return FlushOutstanding(cts.Token);
    }

    /// <inheritdoc/>
    public void Flush(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        FlushOutstanding(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
    }

    // Returns how many messages were not reported in time, as Confluent.Kafka does.
    private int FlushOutstanding(CancellationToken cancellationToken)
    {
        using var wake = cancellationToken.Register(() =>
        {
            lock (_outstandingGate)
                Monitor.PulseAll(_outstandingGate);
        });

        while (true)
        {
            try
            {
                _surgewaveProducer?.FlushAsync(cancellationToken).GetAwaiter().GetResult();
            }
            catch (OperationCanceledException)
            {
                // Out of time.
            }

            lock (_outstandingGate)
            {
                if (_outstanding == 0 || cancellationToken.IsCancellationRequested)
                    return _outstanding;
                // Messages still waiting for the connection reach the producer's batches after this flush.
                Monitor.Wait(_outstandingGate, 100);
            }
        }
    }

    /// <inheritdoc/>
    public void InitTransactions(TimeSpan timeout)
    {
        // Surgewave handles transactions internally
        _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Info, "", "Transactions initialized"));
    }

    /// <inheritdoc/>
    public void BeginTransaction()
    {
        // Surgewave handles transactions internally
        _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Info, "", "Transaction begun"));
    }

    /// <inheritdoc/>
    public void CommitTransaction(TimeSpan timeout)
    {
        // Surgewave handles transactions internally
        _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Info, "", "Transaction committed"));
    }

    /// <inheritdoc/>
    public void CommitTransaction() => CommitTransaction(TimeSpan.FromSeconds(30));

    /// <inheritdoc/>
    public void AbortTransaction(TimeSpan timeout)
    {
        // Surgewave handles transactions internally
        _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Info, "", "Transaction aborted"));
    }

    /// <inheritdoc/>
    public void AbortTransaction() => AbortTransaction(TimeSpan.FromSeconds(30));

    /// <inheritdoc/>
    public void SendOffsetsToTransaction(
        IEnumerable<TopicPartitionOffset> offsets,
        IConsumerGroupMetadata groupMetadata,
        TimeSpan timeout)
    {
        // Surgewave handles this internally
        _logHandler?.Invoke(new LogMessage("producer", SyslogLevel.Info, "", "Offsets sent to transaction"));
    }

    /// <inheritdoc/>
    public int AddBrokers(string brokers)
    {
        // Surgewave doesn't support dynamic broker addition
        return 0;
    }

    private byte[]? SerializeKey(TKey? key, string topic)
    {
        if (key is null) return null;

        if (_keySerializer is not null)
        {
            var context = new SerializationContext(MessageComponentType.Key, topic);
            return _keySerializer.Serialize(key, context);
        }

        return SerializeDefault(key, topic);
    }

    private byte[]? SerializeValue(TValue? value, string topic)
    {
        if (value is null) return null;

        if (_valueSerializer is not null)
        {
            var context = new SerializationContext(MessageComponentType.Value, topic);
            return _valueSerializer.Serialize(value, context);
        }

        return SerializeDefault(value, topic);
    }

    private static byte[]? SerializeDefault<T>(T? data, string topic)
    {
        if (data is null) return null;

        return data switch
        {
            byte[] bytes => bytes,
            string str => System.Text.Encoding.UTF8.GetBytes(str),
            int i => BitConverter.GetBytes(System.Net.IPAddress.HostToNetworkOrder(i)),
            long l => BitConverter.GetBytes(System.Net.IPAddress.HostToNetworkOrder(l)),
            _ => throw new SerializationException($"No serializer available for type {typeof(T).Name}")
        };
    }

    private static DeliveryResult<TKey, TValue> CreateDeliveryResult(
        ProduceResult result,
        Message<TKey, TValue> message) => new()
    {
        Topic = result.Topic,
        Partition = new Partition(result.Partition),
        Offset = new Offset(result.Offset),
        Timestamp = new Timestamp(result.Timestamp),
        Message = message,
        Status = PersistenceStatus.Persisted
    };

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;

        try
        {
            Flush(TimeSpan.FromSeconds(10));
        }
        catch
        {
            // Ignore flush errors during dispose
        }

        _disposed = true;
        _outgoing.Writer.TryComplete();
        _surgewaveProducer?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _connection.DisposeAsync().AsTask().GetAwaiter().GetResult();

        // What did not get out in time is reported as not delivered.
        _sending?.GetAwaiter().GetResult();
    }
}

/// <summary>
/// Log message for logging callbacks.
/// </summary>
public readonly struct LogMessage
{
    /// <summary>
    /// Creates a new LogMessage.
    /// </summary>
    public LogMessage(string name, SyslogLevel level, string facility, string message)
    {
        Name = name;
        Level = level;
        Facility = facility;
        Message = message;
    }

    /// <summary>The logger name.</summary>
    public string Name { get; }

    /// <summary>The log level.</summary>
    public SyslogLevel Level { get; }

    /// <summary>The facility.</summary>
    public string Facility { get; }

    /// <summary>The log message.</summary>
    public string Message { get; }
}

/// <summary>
/// Syslog severity levels.
/// </summary>
public enum SyslogLevel
{
    /// <summary>Emergency.</summary>
    Emergency = 0,
    /// <summary>Alert.</summary>
    Alert = 1,
    /// <summary>Critical.</summary>
    Critical = 2,
    /// <summary>Error.</summary>
    Error = 3,
    /// <summary>Warning.</summary>
    Warning = 4,
    /// <summary>Notice.</summary>
    Notice = 5,
    /// <summary>Info.</summary>
    Info = 6,
    /// <summary>Debug.</summary>
    Debug = 7
}
