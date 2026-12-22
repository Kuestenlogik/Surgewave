using Kuestenlogik.Surgewave.Client.Native;
using System.Diagnostics;
using Confluent.Kafka.Internal;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using SurgewaveConsumer = Kuestenlogik.Surgewave.Client.Abstractions.IConsumer<byte[], byte[]>;
using SurgewaveConsumeResult = Kuestenlogik.Surgewave.Client.Consumer.ConsumeResult<byte[], byte[]>;

namespace Confluent.Kafka;

/// <summary>
/// A Confluent.Kafka-compatible consumer that wraps Surgewave.Client.
/// </summary>
/// <typeparam name="TKey">The message key type.</typeparam>
/// <typeparam name="TValue">The message value type.</typeparam>
internal sealed class Consumer<TKey, TValue> : IConsumer<TKey, TValue>
{
    // How long a consume without a timeout of its own, or one that cannot reach a broker, waits before it says so.
    private static readonly TimeSpan IdleWait = TimeSpan.FromMilliseconds(100);

    private readonly Connection _connection;
    private readonly Action<ConsumerOptions<byte[], byte[]>> _configure;
    private SurgewaveConsumer? _surgewaveConsumer;

    // What is asked of the consumer before it is connected.
    private readonly List<Action<SurgewaveConsumer>> _pending = [];
    private readonly IDeserializer<TKey>? _keyDeserializer;
    private readonly IDeserializer<TValue>? _valueDeserializer;
    private readonly Action<Error>? _errorHandler;
    private readonly Action<LogMessage>? _logHandler;
    private readonly Action<string>? _statisticsHandler;
    private readonly Action<IEnumerable<TopicPartition>>? _partitionsAssignedHandler;
    private readonly Action<IEnumerable<TopicPartitionOffset>>? _partitionsRevokedHandler;
    private readonly Action<IEnumerable<TopicPartitionOffset>>? _partitionsLostHandler;
    private readonly Action<CommittedOffsets>? _offsetsCommittedHandler;
    private readonly List<string> _subscription = [];
    private readonly List<TopicPartition> _assignment = [];
    private readonly Dictionary<TopicPartition, Offset> _storedOffsets = [];
    private readonly Dictionary<TopicPartition, Offset> _positions = [];
    private readonly string? _groupId;
    private bool _inRebalanceHandler;
    private bool _disposed;
    private bool _closed;

    internal Consumer(
        ClientConfig config,
        Action<ConsumerOptions<byte[], byte[]>> configure,
        IDeserializer<TKey>? keyDeserializer,
        IDeserializer<TValue>? valueDeserializer,
        string? groupId,
        Action<Error>? errorHandler,
        Action<LogMessage>? logHandler,
        Action<string>? statisticsHandler,
        Action<IEnumerable<TopicPartition>>? partitionsAssignedHandler,
        Action<IEnumerable<TopicPartitionOffset>>? partitionsRevokedHandler,
        Action<IEnumerable<TopicPartitionOffset>>? partitionsLostHandler,
        Action<CommittedOffsets>? offsetsCommittedHandler)
    {
        _connection = new Connection(config);
        _configure = configure;
        _keyDeserializer = keyDeserializer;
        _valueDeserializer = valueDeserializer;
        _groupId = groupId;
        _errorHandler = errorHandler;
        _logHandler = logHandler;
        _statisticsHandler = statisticsHandler;
        _partitionsAssignedHandler = partitionsAssignedHandler;
        _partitionsRevokedHandler = partitionsRevokedHandler;
        _partitionsLostHandler = partitionsLostHandler;
        _offsetsCommittedHandler = offsetsCommittedHandler;
        Name = $"surgewave-consumer-{Guid.NewGuid():N}";
    }

    /// <inheritdoc/>
    public string Name { get; }

    /// <inheritdoc/>
    public string? MemberId => (_surgewaveConsumer as SurgewaveConsumer<byte[], byte[]>)?.MemberId;

    /// <inheritdoc/>
    public List<TopicPartition> Assignment => [.. _assignment];

    /// <inheritdoc/>
    public List<string> Subscription => [.. _subscription];

    /// <inheritdoc/>
    public IConsumerGroupMetadata ConsumerGroupMetadata =>
        new ConsumerGroupMetadataImpl(_groupId ?? string.Empty);

    /// <inheritdoc/>
    public void Subscribe(string topic) => Subscribe([topic]);

    /// <inheritdoc/>
    public void Subscribe(IEnumerable<string> topics)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // As in Confluent.Kafka this replaces the subscription, and the partitions arrive in a later Consume().
        var topicList = topics.ToList();
        LetGoOfPartitions();
        _subscription.AddRange(topicList);
        Do(consumer => consumer.Subscribe([.. topicList]));
    }

    /// <inheritdoc/>
    public void Unsubscribe()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        LetGoOfPartitions();
    }

    private void LetGoOfPartitions()
    {
        if (_subscription.Count == 0 && _assignment.Count == 0)
            return;

        _pending.Clear();
        if (_surgewaveConsumer is SurgewaveConsumer<byte[], byte[]> native)
            native.UnsubscribeAsync().GetAwaiter().GetResult(); // raises the event
        if (_subscription.Count > 0)
            OnRevoked([.. _assignment], lost: false);

        _subscription.Clear();
        _assignment.Clear();
        _positions.Clear();
    }

    /// <inheritdoc/>
    public void Assign(IEnumerable<TopicPartition> partitions) =>
        Assign(partitions.Select(tp => new TopicPartitionOffset(tp, new Offset(0))));

    /// <inheritdoc/>
    public void Assign(IEnumerable<TopicPartitionOffset> partitions)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_inRebalanceHandler)
        {
            // A handler that assigns what it was told of only has a say in where that starts.
            foreach (var tpo in partitions.Where(p => !p.Offset.IsSpecial))
                Seek(tpo);
            return;
        }

        LetGoOfPartitions();
        foreach (var tpo in partitions)
        {
            _assignment.Add(tpo.TopicPartition);
            Do(consumer => consumer.Assign(tpo.Topic, tpo.Partition.Value, Resolve(tpo)));
        }
    }

    /// <inheritdoc/>
    public void Unassign()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_inRebalanceHandler)
            LetGoOfPartitions();
    }

    private void Do(Action<SurgewaveConsumer> action)
    {
        if (_surgewaveConsumer is { } consumer)
            action(consumer);
        else
            _pending.Add(action);
    }

    // Beginning and End are asked of the broker; the consumer behind the wrapper knows only offsets.
    private long Resolve(TopicPartitionOffset tpo)
    {
        if (!tpo.Offset.IsSpecial || _connection.ClientAsync().GetAwaiter().GetResult().NativeClient is not { } native)
            return tpo.Offset.Value;

        return (tpo.Offset == Offset.End
            ? native.Messaging.GetLatestOffsetAsync(tpo.Topic, tpo.Partition.Value)
            : native.Messaging.GetEarliestOffsetAsync(tpo.Topic, tpo.Partition.Value)).GetAwaiter().GetResult();
    }

    /// <summary>
    /// Connects if that has not happened yet, and says whether there is a connection. While there is none the error
    /// handler is told and the caller goes on, as with Confluent.Kafka: the broker may come back.
    /// </summary>
    private bool Connect(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (_surgewaveConsumer is not null)
            return true;

        var connecting = _connection.ClientAsync();
        try
        {
            _surgewaveConsumer = connecting.WaitAsync(timeout, cancellationToken).GetAwaiter().GetResult().CreateConsumer(_configure);
        }
        catch (TimeoutException) when (!connecting.IsFaulted)
        {
            return false;
        }
        catch (Exception ex) when (connecting.IsFaulted && Connection.ToError(ex) is { IsFatal: false } error)
        {
            _errorHandler?.Invoke(error);
            return false;
        }

        if (_surgewaveConsumer is SurgewaveConsumer<byte[], byte[]> native)
        {
            native.PartitionsAssigned += (_, e) => OnAssigned([.. e.Partitions.Select(ToTopicPartition)]);
            native.PartitionsRevoked += (_, e) =>
            {
                // Partitions somebody assigned himself are not the group's to revoke.
                if (_subscription.Count > 0)
                    OnRevoked([.. e.Partitions.Select(ToTopicPartition)], e.Lost);
            };
        }

        foreach (var action in _pending)
            action(_surgewaveConsumer);
        _pending.Clear();
        return true;
    }

    private static TopicPartition ToTopicPartition((string Topic, int Partition) partition) => new(partition.Topic, partition.Partition);

    private void OnAssigned(List<TopicPartition> partitions)
    {
        _assignment.AddRange(partitions);
        InRebalanceHandler(() => _partitionsAssignedHandler?.Invoke(partitions));
    }

    private void OnRevoked(List<TopicPartition> partitions, bool lost)
    {
        if (partitions.Count == 0)
            return;

        // The handler still sees the partitions, and may commit for them unless they are lost.
        var positions = partitions.Select(tp => new TopicPartitionOffset(tp, Position(tp))).ToList();
        InRebalanceHandler(() => (lost ? _partitionsLostHandler : _partitionsRevokedHandler)?.Invoke(positions));
        foreach (var partition in partitions)
        {
            _assignment.Remove(partition);
            _positions.Remove(partition);
        }
    }

    private void InRebalanceHandler(Action handler)
    {
        _inRebalanceHandler = true;
        try
        {
            handler();
        }
        finally
        {
            _inRebalanceHandler = false;
        }
    }

    // The Kafka protocol's consumer has no events to tell of its partitions.
    private void CompareAssignment()
    {
        if (_surgewaveConsumer is null or SurgewaveConsumer<byte[], byte[]> || _subscription.Count == 0)
            return;

        var current = _surgewaveConsumer.Assignment.Select(ToTopicPartition).ToHashSet();
        OnRevoked([.. _assignment.Where(p => !current.Contains(p))], lost: false);
        if (current.Except(_assignment).ToList() is { Count: > 0 } assigned)
            OnAssigned(assigned);
    }

    /// <inheritdoc/>
    public ConsumeResult<TKey, TValue>? Consume(int millisecondsTimeout) =>
        Consume(TimeSpan.FromMilliseconds(millisecondsTimeout));

    /// <inheritdoc/>
    public ConsumeResult<TKey, TValue>? Consume(TimeSpan timeout)
    {
        var watch = Stopwatch.StartNew();
        while (true)
        {
            var remaining = timeout < TimeSpan.Zero ? Timeout.InfiniteTimeSpan : timeout - watch.Elapsed;
            if (remaining < TimeSpan.Zero && remaining != Timeout.InfiniteTimeSpan)
                remaining = TimeSpan.Zero;

            if (Consume(remaining, CancellationToken.None) is { } result)
                return result;
            if (remaining == TimeSpan.Zero)
                return null;
        }
    }

    /// <inheritdoc/>
    public ConsumeResult<TKey, TValue>? Consume(CancellationToken cancellationToken = default)
        => Consume(Timeout.InfiniteTimeSpan, cancellationToken);

    private ConsumeResult<TKey, TValue>? Consume(TimeSpan timeout, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_closed)
            throw new KafkaException(new Error(ErrorCode.Local_State, "Consumer is closed"));

        var idle = timeout == Timeout.InfiniteTimeSpan || timeout > IdleWait ? IdleWait : timeout;
        try
        {
            if (_subscription.Count == 0 && _assignment.Count == 0 || !Connect(timeout, cancellationToken))
            {
                Task.Delay(idle, cancellationToken).GetAwaiter().GetResult();
                return null;
            }

            var consuming = timeout == Timeout.InfiniteTimeSpan
                ? _surgewaveConsumer!.ConsumeAsync(cancellationToken)
                : _surgewaveConsumer!.ConsumeAsync(timeout, cancellationToken);
            var result = consuming.GetAwaiter().GetResult();
            CompareAssignment();
            if (result is null)
                return null;

            var converted = ConvertConsumeResult(result);
            _positions[new TopicPartition(result.Topic, result.Partition)] = result.Offset + 1;
            return converted;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception ex)
        {
            var error = Connection.ToError(ex);
            _errorHandler?.Invoke(error);
            if (!error.IsFatal)
            {
                // The broker is gone for now, and the next call tries again.
                Task.Delay(idle, CancellationToken.None).GetAwaiter().GetResult();
                return null;
            }
            throw new ConsumeException(error);
        }
    }

    // Offsets belong to messages, and these to a connection.
    private SurgewaveConsumer Connected => _surgewaveConsumer
        ?? throw new KafkaException(new Error(ErrorCode.Local_NoOffset, "Nothing has been consumed yet"));

    /// <inheritdoc/>
    public List<TopicPartitionOffset> Commit()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        try
        {
            Connected.CommitAsync().GetAwaiter().GetResult();

            foreach (var (partition, position) in _positions)
                _storedOffsets.TryAdd(partition, position);
            var committed = _storedOffsets
                .Select(kvp => new TopicPartitionOffset(kvp.Key, kvp.Value))
                .ToList();

            _offsetsCommittedHandler?.Invoke(new CommittedOffsets(committed, Error.NoError));
            _storedOffsets.Clear();

            return committed;
        }
        catch (Exception ex)
        {
            var error = (ex as KafkaException)?.Error ?? Connection.ToError(ex);
            _errorHandler?.Invoke(error);
            throw new KafkaException(error);
        }
    }

    /// <inheritdoc/>
    public void Commit(ConsumeResult<TKey, TValue> result)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var tpo = new Kuestenlogik.Surgewave.Client.Abstractions.TopicPartitionOffset(
            result.Topic,
            result.Partition.Value,
            result.Offset.Value + 1); // Commit next offset

        try
        {
            Connected.CommitAsync(tpo).GetAwaiter().GetResult();

            var committed = new List<TopicPartitionOffset> { new(result.Topic, result.Partition, result.Offset + 1) };
            _offsetsCommittedHandler?.Invoke(new CommittedOffsets(committed, Error.NoError));
        }
        catch (Exception ex)
        {
            var error = (ex as KafkaException)?.Error ?? Connection.ToError(ex);
            _errorHandler?.Invoke(error);
            throw new KafkaException(error);
        }
    }

    /// <inheritdoc/>
    public void Commit(IEnumerable<TopicPartitionOffset> offsets)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var offsetList = offsets.ToList();
        var surgewaveOffsets = offsetList
            .Select(o => new Kuestenlogik.Surgewave.Client.Abstractions.TopicPartitionOffset(
                o.Topic, o.Partition.Value, o.Offset.Value))
            .ToList();

        try
        {
            Connected.CommitAsync(surgewaveOffsets).GetAwaiter().GetResult();

            _offsetsCommittedHandler?.Invoke(new CommittedOffsets(offsetList, Error.NoError));
        }
        catch (Exception ex)
        {
            var error = (ex as KafkaException)?.Error ?? Connection.ToError(ex);
            _errorHandler?.Invoke(error);
            throw new KafkaException(error);
        }
    }

    /// <inheritdoc/>
    public void Seek(TopicPartitionOffset topicPartitionOffset)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        Do(consumer => consumer.Seek(
            topicPartitionOffset.Topic,
            topicPartitionOffset.Partition.Value,
            Resolve(topicPartitionOffset)));
    }

    /// <inheritdoc/>
    public void StoreOffset(ConsumeResult<TKey, TValue> result) =>
        StoreOffset(new TopicPartitionOffset(result.Topic, result.Partition, result.Offset + 1));

    /// <inheritdoc/>
    public void StoreOffset(TopicPartitionOffset offset)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _storedOffsets[offset.TopicPartition] = offset.Offset;
    }

    /// <inheritdoc/>
    public void Pause(IEnumerable<TopicPartition> partitions)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var paused = partitions.Select(p => (p.Topic, p.Partition.Value)).ToArray();
        Do(consumer => (consumer as SurgewaveConsumer<byte[], byte[]>)?.Pause(paused));
        _logHandler?.Invoke(new LogMessage("consumer", SyslogLevel.Info, "", "Partitions paused"));
    }

    /// <inheritdoc/>
    public void Resume(IEnumerable<TopicPartition> partitions)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var resumed = partitions.Select(p => (p.Topic, p.Partition.Value)).ToArray();
        Do(consumer => (consumer as SurgewaveConsumer<byte[], byte[]>)?.Resume(resumed));
        _logHandler?.Invoke(new LogMessage("consumer", SyslogLevel.Info, "", "Partitions resumed"));
    }

    /// <inheritdoc/>
    public Offset Committed(TopicPartition topicPartition, TimeSpan timeout)
    {
        var offsets = Committed([topicPartition], timeout);
        return offsets.FirstOrDefault()?.Offset ?? Offset.Unset;
    }

    /// <inheritdoc/>
    public List<TopicPartitionOffset> Committed(IEnumerable<TopicPartition> partitions, TimeSpan timeout)
    {
        // Return stored offsets or Unset
        return partitions
            .Select(tp => new TopicPartitionOffset(
                tp,
                _storedOffsets.TryGetValue(tp, out var o) ? o : Offset.Unset))
            .ToList();
    }

    /// <inheritdoc/>
    public Offset Position(TopicPartition partition) =>
        _positions.TryGetValue(partition, out var o) ? o : Offset.Unset;

    /// <inheritdoc/>
    public void Close()
    {
        if (_closed) return;

        // The handler may commit; after it the consumer commits itself, where it does so, and leaves the group.
        if (_subscription.Count > 0)
            OnRevoked([.. _assignment], lost: false);
        _closed = true;
        _subscription.Clear();
        _assignment.Clear();
        _pending.Clear();
        _surgewaveConsumer?.DisposeAsync().AsTask().GetAwaiter().GetResult();

        _logHandler?.Invoke(new LogMessage("consumer", SyslogLevel.Info, "", "Consumer closed"));
    }

    /// <inheritdoc/>
    public int AddBrokers(string brokers) => 0;

    /// <inheritdoc/>
    public WatermarkOffsets GetWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
        new(Offset.Beginning, Offset.End);

    /// <inheritdoc/>
    public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition) =>
        new(Offset.Beginning, Offset.End);

    private ConsumeResult<TKey, TValue> ConvertConsumeResult(SurgewaveConsumeResult result)
    {
        var key = DeserializeKey(result.Key, result.Topic);
        var value = DeserializeValue(result.Value, result.Topic);

        return new ConsumeResult<TKey, TValue>
        {
            Topic = result.Topic,
            Partition = new Partition(result.Partition),
            Offset = new Offset(result.Offset),
            Timestamp = new Timestamp(result.Timestamp),
            Message = new Message<TKey, TValue>
            {
                Key = key,
                Value = value,
                Headers = result.Headers is not null ? Headers.FromDictionary(result.Headers) : null
            },
            IsPartitionEOF = false
        };
    }

    private TKey? DeserializeKey(byte[]? data, string topic)
    {
        if (data is null) return default;

        if (_keyDeserializer is not null)
        {
            var context = new SerializationContext(MessageComponentType.Key, topic);
            return _keyDeserializer.Deserialize(data, false, context);
        }

        return DeserializeDefault<TKey>(data);
    }

    private TValue? DeserializeValue(byte[]? data, string topic)
    {
        if (data is null) return default;

        if (_valueDeserializer is not null)
        {
            var context = new SerializationContext(MessageComponentType.Value, topic);
            return _valueDeserializer.Deserialize(data, false, context);
        }

        return DeserializeDefault<TValue>(data);
    }

    private static T? DeserializeDefault<T>(byte[]? data)
    {
        if (data is null) return default;

        if (typeof(T) == typeof(byte[]))
            return (T)(object)data;

        if (typeof(T) == typeof(string))
            return (T)(object)System.Text.Encoding.UTF8.GetString(data);

        if (typeof(T) == typeof(int) && data.Length >= 4)
            return (T)(object)System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(data, 0));

        if (typeof(T) == typeof(long) && data.Length >= 8)
            return (T)(object)System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt64(data, 0));

        throw new DeserializationException($"No deserializer available for type {typeof(T).Name}");
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;

        Close();
        _disposed = true;
        _connection.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    private sealed class ConsumerGroupMetadataImpl(string groupId) : IConsumerGroupMetadata
    {
        public string GroupId => groupId;
    }
}

/// <summary>
/// Committed offsets with possible error.
/// </summary>
public class CommittedOffsets
{
    /// <summary>
    /// Creates new CommittedOffsets.
    /// </summary>
    public CommittedOffsets(IList<TopicPartitionOffset> offsets, Error error)
    {
        Offsets = offsets;
        Error = error;
    }

    /// <summary>
    /// The committed offsets.
    /// </summary>
    public IList<TopicPartitionOffset> Offsets { get; }

    /// <summary>
    /// Any error that occurred.
    /// </summary>
    public Error Error { get; }
}
