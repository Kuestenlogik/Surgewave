using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Util;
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

    /// <summary>
    /// Hands a record batch to the broker that leads the partition (#335): the offset it was appended at, null when
    /// it was not. Absent on a broker without a cluster.
    /// </summary>
    public Func<TopicPartition, ReadOnlyMemory<byte>, CancellationToken, Task<long?>>? AppendAtLeader { get; init; }
}

/// <summary>
/// Writes a payload as the one record of a batch (#333), after the questions the other produce paths ask.
/// </summary>
/// <remarks>
/// A client of these protocols knows neither partitions nor leaders: the record goes where its key belongs, and to
/// another broker where that one leads the partition (#335).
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
    public async ValueTask<PayloadProduceResult> ProduceAsync(PayloadRecord record, CancellationToken cancellationToken = default)
    {
        var topic = record.Topic;
        // As the cluster knows it: this broker may hold none of the topic's partitions.
        var metadata = _logManager.KnownTopic(topic);
        if (metadata is null)
        {
            // The cluster leads a partition of it, though its topic is not known here yet: it is not created over that.
            if (_options.IsNotLedHere?.Invoke(new TopicPartition { Topic = topic, Partition = record.Partition ?? 0 }) == true)
                return Refused(PayloadProduceStatus.NotLeader, record.Partition ?? 0);
            if (!_options.AutoCreateTopics)
                return Refused(PayloadProduceStatus.UnknownTopic, record.Partition ?? 0);
            metadata = await CreateTopicAsync(topic, cancellationToken).ConfigureAwait(false);
        }

        var partitions = Math.Max(1, metadata.PartitionCount);
        var index = record.Partition ?? (record.Key.IsEmpty ? 0 : KeyPartition.Of(record.Key.Span, partitions));
        if (index < 0 || index >= partitions)
            return Refused(PayloadProduceStatus.UnknownPartition, index);

        if (metadata.IsReadOnly)
            return Refused(PayloadProduceStatus.ReadOnlyTopic, index);

        if (CompactedTopicKeys.Refuses(metadata, record.Key))
            return Refused(PayloadProduceStatus.InvalidRecord, index);

        if (_logManager.RefusalForSize(topic, (long)record.Key.Length + record.Value.Length + record.Headers.Length) is not null)
            return Refused(PayloadProduceStatus.TooLarge, index);

        var partition = new TopicPartition { Topic = topic, Partition = index };
        var ledElsewhere = _options.IsNotLedHere?.Invoke(partition) == true;
        if (!ledElsewhere && _logManager.IsLogDirOffline(partition))
            return Refused(PayloadProduceStatus.NotLeader, index);

        var timestamp = record.Timestamp ?? _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
        var batch = _serializer.SerializeMessages(
        [
            new Message
            {
                Offset = 0,
                Timestamp = timestamp,
                Key = record.Key,
                Value = record.Value,
                Headers = record.Headers,
            },
        ]);

        long offset;
        if (ledElsewhere)
        {
            if (_options.AppendAtLeader is not { } appendAtLeader
                || await appendAtLeader(partition, batch, cancellationToken).ConfigureAwait(false) is not { } appended)
                return Refused(PayloadProduceStatus.NotLeader, index);
            offset = appended;
        }
        else
        {
            // Trusted: the serializer has just written this batch's checksum.
            offset = await _logManager.AppendBatchAsync(partition, batch, BatchCrcMode.Trusted, cancellationToken)
                .ConfigureAwait(false);
        }

        return new PayloadProduceResult(PayloadProduceStatus.Appended, index, offset) { Timestamp = timestamp };
    }

    // Through the controller in a cluster, as every creation (#214).
    private async Task<TopicMetadata> CreateTopicAsync(string topic, CancellationToken cancellationToken)
    {
        try
        {
            return await _logManager.CreateTopicAsync(
                topic, _options.DefaultNumPartitions, _options.DefaultReplicationFactor, config: null, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TopicExistsException) when (_logManager.KnownTopic(topic) is not null)
        {
            // Another first record was faster.
            return _logManager.KnownTopic(topic)!;
        }
    }

    private static PayloadProduceResult Refused(PayloadProduceStatus status, int partition) => new(status, partition, -1);
}
