using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>What <see cref="PayloadProducer"/> is told by its host.</summary>
public sealed class PayloadProducerOptions
{
    /// <summary>Whether a topic that does not exist is created by its first record.</summary>
    public required bool AutoCreateTopics { get; init; }

    /// <summary>The partition count of a topic created so.</summary>
    public int DefaultNumPartitions { get; init; } = 1;

    /// <summary>The replication factor of a topic created so.</summary>
    public short DefaultReplicationFactor { get; init; } = 1;

    /// <summary>
    /// Whether this broker knows that it does not lead a partition (#164). Absent on a broker without a cluster,
    /// which leads all it has.
    /// </summary>
    public Func<TopicPartition, bool>? IsNotLedHere { get; init; }
}

/// <summary>
/// Writes a payload as the one record of a batch (#333), after the questions the other produce paths ask.
/// </summary>
/// <remarks>
/// The record goes to partition 0: the adapters read partition 0 alone, and a client of theirs expects what it
/// published to a topic in the order it published it.
/// </remarks>
public sealed class PayloadProducer : IPayloadProducer
{
    private readonly LogManager _logManager;
    private readonly PayloadProducerOptions _options;
    private readonly RecordBatchSerializer _serializer;
    private readonly TimeProvider _timeProvider;

    /// <summary>Creates the producer over <paramref name="logManager"/>.</summary>
    public PayloadProducer(
        LogManager logManager,
        PayloadProducerOptions options,
        RecordBatchSerializer? serializer = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(logManager);
        ArgumentNullException.ThrowIfNull(options);
        _logManager = logManager;
        _options = options;
        _serializer = serializer ?? new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance);
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public async ValueTask<PayloadProduceResult> ProduceAsync(
        string topic, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, CancellationToken cancellationToken = default)
    {
        var partition = new TopicPartition { Topic = topic, Partition = 0 };
        var metadata = _logManager.GetTopicMetadata(topic);
        if (metadata is null)
        {
            // The cluster may know the topic though this broker holds none of it: then it is led elsewhere.
            if (_options.IsNotLedHere?.Invoke(partition) == true)
                return new PayloadProduceResult(PayloadProduceStatus.NotLeader, 0, -1);
            if (!_options.AutoCreateTopics)
                return new PayloadProduceResult(PayloadProduceStatus.UnknownTopic, 0, -1);

            metadata = await _logManager.CreateTopicAsync(
                topic, _options.DefaultNumPartitions, _options.DefaultReplicationFactor, config: null, cancellationToken)
                .ConfigureAwait(false);
        }

        if (_options.IsNotLedHere?.Invoke(partition) == true || _logManager.IsLogDirOffline(partition))
            return new PayloadProduceResult(PayloadProduceStatus.NotLeader, 0, -1);

        if (CompactedTopicKeys.Refuses(metadata, key))
            return new PayloadProduceResult(PayloadProduceStatus.InvalidRecord, 0, -1);

        if (_logManager.RefusalForSize(topic, (long)key.Length + value.Length) is not null)
            return new PayloadProduceResult(PayloadProduceStatus.TooLarge, 0, -1);

        var batch = _serializer.SerializeMessages(
        [
            new Message
            {
                Offset = 0,
                Timestamp = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
                Key = key,
                Value = value,
                Headers = ReadOnlyMemory<byte>.Empty,
            },
        ]);

        // Trusted: the serializer has just written this batch's checksum.
        var offset = await _logManager.AppendBatchAsync(partition, batch, BatchCrcMode.Trusted, cancellationToken)
            .ConfigureAwait(false);
        return new PayloadProduceResult(PayloadProduceStatus.Appended, 0, offset);
    }
}
