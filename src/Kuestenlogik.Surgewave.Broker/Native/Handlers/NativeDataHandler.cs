using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.Native.Operations.Transactions;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Native.Handlers;

/// <summary>
/// Handler for native protocol data operations: Produce, ProduceBatch, ProduceTransactional, Fetch, ListOffsets, CommitOffset, FetchOffset, Nack.
/// </summary>
public sealed class NativeDataHandler : INativeRequestHandler
{
    private readonly BrokerConfig _config;
    private readonly LogManager _logManager;
    private readonly RecordBatchSerializer _recordBatchSerializer;
    private readonly NativeGroupCoordinator _groupCoordinator;
    private readonly DlqManager? _dlqManager;
    private readonly TransactionCoordinator? _transactions;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<NativeDataHandler> _logger;

    /// <summary>How long a request waits for a topic the cluster has and this broker is about to.</summary>
    private static readonly TimeSpan TopicArrival = TimeSpan.FromSeconds(5);

    /// <inheritdoc/>
    public IEnumerable<SurgewaveOpCode> SupportedOpCodes =>
    [
        SurgewaveOpCode.Produce,
        SurgewaveOpCode.ProduceBatch,
        SurgewaveOpCode.ProduceTransactional,
        SurgewaveOpCode.Fetch,
        SurgewaveOpCode.ListOffsets,
        SurgewaveOpCode.CommitOffset,
        SurgewaveOpCode.FetchOffset,
        SurgewaveOpCode.Nack
    ];

    private IPartitionLeadership? _partitionLeadership;

    /// <summary>
    /// Supplies the leadership view once clustering exists (#164). Unset — single broker,
    /// embedded — leaves the produce path exactly as it was.
    /// </summary>
    public void SetPartitionLeadership(IPartitionLeadership? leadership)
        => _partitionLeadership = leadership;

    private IPartitionCommitGate? _commitGate;

    /// <summary>
    /// Supplies what knows which records the in-sync replicas have, for a produce that asks for that (#282). Unset, the
    /// broker's own log is all there is.
    /// </summary>
    public void SetCommitGate(IPartitionCommitGate? commitGate) => _commitGate = commitGate;

    // As long as a Kafka producer that names no timeout of its own waits.
    private static readonly TimeSpan ReplicationTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Creates the native data handler.</summary>
    public NativeDataHandler(
        BrokerConfig config,
        LogManager logManager,
        RecordBatchSerializer recordBatchSerializer,
        NativeGroupCoordinator groupCoordinator,
        ILogger<NativeDataHandler> logger,
        TimeProvider? timeProvider = null,
        DlqManager? dlqManager = null,
        TransactionCoordinator? transactions = null)
    {
        _config = config;
        _logManager = logManager;
        _recordBatchSerializer = recordBatchSerializer;
        _groupCoordinator = groupCoordinator;
        _dlqManager = dlqManager;
        _transactions = transactions;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
    }

    /// <summary>
    /// Whether the partition is one of a topic of the cluster that another broker leads: asked where this broker has
    /// no metadata of its own for the topic, which is the case on a broker that hosts no replica of it.
    /// </summary>
    /// <remarks>
    /// Such a topic is not a missing one (#268). It was taken for one and auto-created, which the metadata log
    /// refuses — the topic exists — and the exception ended the connection's requests without an answer to this
    /// one. The embedded Connect worker of a broker that hosts no replica of the worker's config topic asks for the
    /// topic's offsets when it starts, and waited for the answer for as long as the broker ran. NotLeader is what a
    /// produce for a partition led elsewhere is answered with (#164), and what a client retries with fresh metadata.
    /// </remarks>
    private bool IsTheClustersAndLedElsewhere(string topic, int partition) =>
        _partitionLeadership?.IsNotLedHere(new TopicPartition { Topic = topic, Partition = partition }) == true;

    /// <summary>
    /// Whether the partition cannot be read here: another broker leads it and this one has no replica of it.
    /// </summary>
    /// <remarks>
    /// A broker knows the topic as soon as it hosts one of its partitions, so the question of
    /// <see cref="IsTheClustersAndLedElsewhere"/> is not asked for the others. A fetch from such a partition
    /// opened an empty log for it and was answered from there, with no records, for as long as the client asked (#282).
    /// A replica is still read from: what it has is what the leader has committed.
    /// </remarks>
    private bool HasNoReplicaHere(TopicPartition partition) =>
        IsTheClustersAndLedElsewhere(partition.Topic, partition.Partition) && _logManager.GetLog(partition) is null;

    /// <inheritdoc/>
    public Task HandleAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        return context.Header.OpCode switch
        {
            SurgewaveOpCode.Produce => HandleProduceAsync(context, payload, transaction: null, cancellationToken),
            SurgewaveOpCode.ProduceBatch => HandleProduceBatchAsync(context, payload, cancellationToken),
            SurgewaveOpCode.ProduceTransactional => HandleProduceTransactionalAsync(context, payload, cancellationToken),
            SurgewaveOpCode.Fetch => HandleFetchAsync(context, payload, cancellationToken),
            SurgewaveOpCode.ListOffsets => HandleListOffsetsAsync(context, payload, cancellationToken),
            SurgewaveOpCode.CommitOffset => HandleCommitOffsetAsync(context, payload, cancellationToken),
            SurgewaveOpCode.FetchOffset => HandleFetchOffsetAsync(context, payload, cancellationToken),
            SurgewaveOpCode.Nack => HandleNackAsync(context, payload, cancellationToken),
            _ => Task.CompletedTask
        };
    }

    /// <summary>The transaction a produce belongs to (#44).</summary>
    private sealed record ProducerTransaction(string TransactionalId, long ProducerId, short ProducerEpoch);

    private Task HandleProduceTransactionalAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        var transactionalId = reader.ReadString();
        var producerId = reader.ReadInt64();
        var producerEpoch = reader.ReadInt16();

        if (string.IsNullOrEmpty(transactionalId))
        {
            return context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.InvalidRequest, "Transactional id required", cancellationToken);
        }

        if (_transactions == null)
        {
            return context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.NotCoordinator, "Transaction coordinator not available", cancellationToken);
        }

        return HandleProduceAsync(
            context, payload[reader.Position..], new ProducerTransaction(transactionalId, producerId, producerEpoch), cancellationToken);
    }

    /// <summary>
    /// Creates a topic a request names and this broker does not know. Another client may have created it a moment before: the
    /// cluster has it then and it is on its way to this broker, which is waited for. The request was answered
    /// <see cref="SurgewaveErrorCode.InternalError"/>. Null where it does not come — this broker has no replica of it — for
    /// which the client asks the cluster anew.
    /// </summary>
    private async Task<TopicMetadata?> AutoCreateAsync(string topic, CancellationToken cancellationToken)
    {
        try
        {
            return await _logManager.CreateTopicAsync(
                topic, _config.DefaultNumPartitions, _config.DefaultReplicationFactor, config: null, cancellationToken);
        }
        catch (TopicExistsException)
        {
            using var bound = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            bound.CancelAfter(TopicArrival);
            try
            {
                while (true)
                {
                    // Taken before the look, so that a topic that comes between the two is not missed.
                    var changed = _logManager.TopicsChanged;
                    if (_logManager.GetTopicMetadata(topic) is { } arrived)
                        return arrived;
                    await changed.WaitAsync(bound.Token);
                }
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return null;
            }
        }
    }

    private async Task HandleProduceAsync(
        NativeRequestContext context, ReadOnlyMemory<byte> payload, ProducerTransaction? transaction, CancellationToken cancellationToken)
    {
        var span = payload.Span;
        var position = 0;

        // Read topic string
        var topicLength = BinaryPrimitives.ReadInt16BigEndian(span[position..]);
        position += 2;

        // Use interned topic name to avoid repeated string allocations (same cache as ParseProduceBatch).
        // The cache verifies bytes on hit — a 32-bit hash collision must not route to the wrong topic (#73).
        var topic = topicLength > 0
            ? _topicNameCache.GetOrAdd(span.Slice(position, topicLength))
            : string.Empty;
        position += topicLength > 0 ? topicLength : 0;

        var partition = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
        position += 4;

        var messageCount = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
        position += 4;

        if (string.IsNullOrEmpty(topic))
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.InvalidRequest, "Topic name required", cancellationToken);
            return;
        }

        var topicMetadata = _logManager.GetTopicMetadata(topic);
        if (topicMetadata == null)
        {
            if (IsTheClustersAndLedElsewhere(topic, partition))
            {
                await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.ProduceAck,
                    SurgewaveErrorCode.NotLeader, ReadOnlyMemory<byte>.Empty, cancellationToken);
                return;
            }

            // Auto-create topic if enabled
            if (_config.AutoCreateTopics)
            {
                _logger.LogInformation("Auto-creating topic {Topic} with {Partitions} partitions", topic, _config.DefaultNumPartitions);
                topicMetadata = await AutoCreateAsync(topic, cancellationToken);
                if (topicMetadata == null)
                {
                    await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                        SurgewaveErrorCode.NotLeader, $"{topic} has not reached this broker", cancellationToken);
                    return;
                }
            }
            else
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.TopicNotFound, $"Topic not found: {topic}", cancellationToken);
                return;
            }
        }

        if (partition < 0 || partition >= topicMetadata.PartitionCount)
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.PartitionNotFound, $"Partition not found: {partition}", cancellationToken);
            return;
        }

        var topicPartition = new TopicPartition { Topic = topic, Partition = partition };

        // Refused rather than appended when another broker leads it (#164), and before any
        // work: a batch we are going to refuse should not be serialised first. The native
        // path is this product's default, so leaving it unchecked while the Kafka path
        // refuses would protect the compatibility surface and not our own.
        // A partition whose log directory has failed is not served either (#162). The native protocol has no storage
        // error; NotLeader is the answer its clients already retry with fresh metadata, which by then names the
        // successor the controller moved the leadership to.
        if (_partitionLeadership?.IsNotLedHere(topicPartition) == true || _logManager.IsLogDirOffline(topicPartition))
        {
            await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.ProduceAck,
                SurgewaveErrorCode.NotLeader, ReadOnlyMemory<byte>.Empty, cancellationToken);
            return;
        }
        // A mirror is written by its cluster link alone (#7); before the transaction below takes note of the batch.
        if (topicMetadata is { IsReadOnly: true })
            throw new TopicReadOnlyException(topic);

        var log = _logManager.GetOrCreateLog(topicPartition);

        // As for a Kafka producer's batch (KIP-890): its transaction must be running, and have the partition.
        if (transaction != null)
        {
            var status = await _transactions!.VerifyTransactionalBatchAsync(
                transaction.TransactionalId, transaction.ProducerId, transaction.ProducerEpoch, topicPartition,
                TransactionVersion.Tv0, cancellationToken);
            if (status != TxnErrorStatus.None)
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    TxnStatusMapper.ToSurgewave(status),
                    $"Transaction {transaction.TransactionalId} does not take the records of {topicPartition}: {status}", cancellationToken);
                return;
            }
        }

        // Re-obtain span after potential await (spans can't be held across await boundaries)
        span = payload.Span;

        // Read messages using zero-copy Memory slicing
        // Use pooled list to reduce GC pressure, TimeProvider extension for fast timestamp
        var messages = ListPool<Message>.Rent(messageCount);
        try
        {
            var baseTimestamp = _timeProvider.GetUnixTimeMilliseconds();
            var baseOffset = log.NextOffset;

            // A compacted topic takes no record without a key (#329), which the Kafka path reads off the client's
            // batch (#323). Here the broker writes the batch, so it is asked while the records are read, and the
            // request is refused as a whole: none of its records is appended.
            var keysRequired = CompactedTopicKeys.AreRequiredBy(topicMetadata);
            var keyless = -1;
            var maxMessageBytes = _logManager.MaxMessageBytesOf(topicMetadata);
            var tooLarge = 0L;

            for (int i = 0; i < messageCount; i++)
            {
                var keyLength = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
                position += 4;

                if (keysRequired && keyLength <= 0)
                {
                    keyless = i;
                    break;
                }

                ReadOnlyMemory<byte> key = keyLength > 0 ? payload.Slice(position, keyLength) : ReadOnlyMemory<byte>.Empty;
                position += keyLength > 0 ? keyLength : 0;

                var valueLength = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
                position += 4;
                var value = valueLength > 0 ? payload.Slice(position, valueLength) : ReadOnlyMemory<byte>.Empty;
                position += valueLength > 0 ? valueLength : 0;

                // Per-message native header block — slice it verbatim so the
                // RecordBatchSerializer can write Kafka-style record headers
                // without re-decoding. The block layout is documented on
                // NativeMessageHeaderCodec.
                var headersStart = position;
                // Only the block length is needed — Decode would materialize a dictionary with a
                // string key and byte[] value per header, all of it discarded (#83).
                var headerBytes = NativeMessageHeaderCodec.GetBlockLength(span[headersStart..]);
                var headers = headerBytes > 0
                    ? payload.Slice(headersStart, headerBytes)
                    : ReadOnlyMemory<byte>.Empty;
                position += headerBytes;

                // Nor one that is larger than the topic takes (#303).
                var size = MessageSizeLimit.SizeOf((long)key.Length + value.Length + headers.Length);
                if (size > maxMessageBytes)
                {
                    tooLarge = size;
                    break;
                }

                messages.Add(new Message
                {
                    Offset = baseOffset + i,
                    Timestamp = baseTimestamp,
                    Key = key,
                    Value = value,
                    Headers = headers
                });
            }

            if (keyless >= 0)
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.InvalidRecord, $"{CompactedTopicKeys.Refusal}: record {keyless} of {topic}", cancellationToken);
                return;
            }

            if (tooLarge > 0)
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.MessageTooLarge, MessageSizeLimit.Refusal(topic, tooLarge, maxMessageBytes), cancellationToken);
                return;
            }

            if (ClientTimestamps(payload.Span, position, messages) is { } timestamps)
            {
                var rules = TimestampRules.Of(topicMetadata.Config, _config.LogMessageTimestampBeforeMaxMs, _config.LogMessageTimestampAfterMaxMs);
                for (var i = 0; i < messages.Count; i++)
                {
                    var timestamp = BinaryPrimitives.ReadInt64BigEndian(payload.Span[(timestamps + i * sizeof(long))..]);
                    if (timestamp < 0)
                        continue;
                    if (!rules.Takes(timestamp, baseTimestamp))
                    {
                        await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode, SurgewaveErrorCode.InvalidRecord,
                            $"The timestamp {timestamp} of record {i} is outside of what {topic} takes", cancellationToken);
                        return;
                    }

                    messages[i] = messages[i] with { Timestamp = timestamp };
                }
            }

            // What the request is answered after, behind the records; a client that names nothing waits for the leader.
            var commitGate = payload.Length >= position + sizeof(short)
                && BinaryPrimitives.ReadInt16BigEndian(payload.Span[position..]) == NativeAcks.AllInSyncReplicas
                    ? _commitGate
                    : null;
            if (commitGate?.CanAdmitDurableWrite(topicPartition) == false)
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.NotEnoughReplicas, $"{topicPartition} has fewer in-sync replicas than min.insync.replicas", cancellationToken);
                return;
            }

            // Serialize to RecordBatch using pooled buffer (zero-allocation hot path)
            var (recordBatch, recordBatchLength) = _recordBatchSerializer.SerializeMessagesPooled(messages);
            try
            {
                if (transaction != null)
                {
                    TransactionalBatches.MarkTransactional(
                        recordBatch.AsSpan(0, recordBatchLength), transaction.ProducerId, transaction.ProducerEpoch);

                    // Before the append, with an offset the batch cannot be below: a read_committed fetch that comes
                    // between the two would otherwise take the batch for one of a committed transaction.
                    _transactions!.RecordTransactionalBatch(topicPartition, transaction.ProducerId, log.NextOffset);
                }

                // Trusted: the serializer just wrote this batch's CRC, so the append does not need
                // a second pass over every byte (#85).
                var actualBaseOffset = await _logManager.AppendBatchAsync(
                    topicPartition, recordBatch.AsMemory(0, recordBatchLength), BatchCrcMode.Trusted, cancellationToken);

                if (commitGate is not null && !await commitGate.WaitForDurableCommitAsync(
                        topicPartition, actualBaseOffset + messageCount, ReplicationTimeout, cancellationToken))
                {
                    await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                        SurgewaveErrorCode.NotEnoughReplicasAfterAppend,
                        $"The in-sync replicas of {topicPartition} did not confirm the records in time", cancellationToken);
                    return;
                }

                // Response: baseOffset(8) + messageCount(4) - use pooled buffer to avoid allocation
                var responsePayload = ArrayPool<byte>.Shared.Rent(12);
                try
                {
                    BinaryPrimitives.WriteInt64BigEndian(responsePayload.AsSpan(0, 8), actualBaseOffset);
                    BinaryPrimitives.WriteInt32BigEndian(responsePayload.AsSpan(8, 4), messageCount);

                    await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.ProduceAck,
                        SurgewaveErrorCode.None, responsePayload.AsMemory(0, 12), cancellationToken);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(responsePayload);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(recordBatch);
            }
        }
        finally
        {
            ListPool<Message>.Return(messages);
        }
    }

    // Where the records' own timestamps begin, behind the acks: one INT64 each, negative for a record without one (#145).
    private static int? ClientTimestamps(ReadOnlySpan<byte> payload, int endOfRecords, List<Message> messages)
        => payload.Length - endOfRecords - sizeof(short) >= (long)messages.Count * sizeof(long) && messages.Count > 0
            ? endOfRecords + sizeof(short)
            : null;

    private async Task HandleProduceBatchAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var parsedBatch = ParseProduceBatch(payload);

        try
        {
            using var writer = new BigEndianWriter();
            writer.Write((short)parsedBatch.Count);

            foreach (var topicBatch in parsedBatch)
            {
                writer.WriteString(topicBatch.Topic);
                writer.Write(topicBatch.Partitions.Count);

                var topicMetadata = _logManager.GetTopicMetadata(topicBatch.Topic);

                // Auto-create topic if enabled and not found; a topic of the cluster this broker hosts no replica of
                // is not one, and its partitions are answered NotLeader below.
                var ledElsewhere = topicMetadata == null
                    && topicBatch.Partitions.Any(p => IsTheClustersAndLedElsewhere(topicBatch.Topic, p.Partition));
                if (topicMetadata == null && !ledElsewhere && _config.AutoCreateTopics)
                {
                    _logger.LogInformation("Auto-creating topic {Topic} with {Partitions} partitions", topicBatch.Topic, _config.DefaultNumPartitions);
                    topicMetadata = await AutoCreateAsync(topicBatch.Topic, cancellationToken);
                    ledElsewhere = topicMetadata == null;
                }

                foreach (var partitionBatch in topicBatch.Partitions)
                {
                    writer.Write(partitionBatch.Partition);

                    if (topicMetadata == null)
                    {
                        writer.Write((short)(ledElsewhere ? SurgewaveErrorCode.NotLeader : SurgewaveErrorCode.TopicNotFound));
                        writer.Write(-1L);
                        continue;
                    }

                    if (partitionBatch.Partition < 0 || partitionBatch.Partition >= topicMetadata.PartitionCount)
                    {
                        writer.Write((short)SurgewaveErrorCode.PartitionNotFound);
                        writer.Write(-1L);
                        continue;
                    }

                    var topicPartition = new TopicPartition { Topic = topicBatch.Topic, Partition = partitionBatch.Partition };

                    // Same refusal as the single-message path (#164). A batched produce
                    // carries several partitions, so this skips the ones we do not lead
                    // rather than failing the whole request — GetOrCreateLog below would
                    // otherwise MATERIALISE a log for a partition led elsewhere.
                    if (_partitionLeadership?.IsNotLedHere(topicPartition) == true
                        || _logManager.IsLogDirOffline(topicPartition))
                    {
                        // Answered like every other partition: the partition's index was written above, and
                        // without its error and offset the answer could not be read past it.
                        writer.Write((short)SurgewaveErrorCode.NotLeader);
                        writer.Write(-1L);
                        continue;
                    }

                    // A mirror is written by its cluster link alone (#7).
                    if (topicMetadata is { IsReadOnly: true })
                    {
                        writer.Write((short)SurgewaveErrorCode.InvalidRequest);
                        writer.Write(-1L);
                        continue;
                    }

                    // No record without a key on a compacted topic (#329); the partition's records are refused
                    // together, the other partitions of the request are not.
                    if (CompactedTopicKeys.AreRequiredBy(topicMetadata) && partitionBatch.Messages.Exists(m => m.Key.IsEmpty))
                    {
                        writer.Write((short)SurgewaveErrorCode.InvalidRecord);
                        writer.Write(-1L);
                        continue;
                    }

                    var maxMessageBytes = _logManager.MaxMessageBytesOf(topicMetadata);
                    if (partitionBatch.Messages.Exists(m =>
                        MessageSizeLimit.SizeOf((long)m.Key.Length + m.Value.Length + m.Headers.Length) > maxMessageBytes))
                    {
                        writer.Write((short)SurgewaveErrorCode.MessageTooLarge);
                        writer.Write(-1L);
                        continue;
                    }

                    var log = _logManager.GetOrCreateLog(topicPartition);

                    // Use pooled list to reduce GC pressure
                    var messages = ListPool<Message>.Rent(partitionBatch.Messages.Count);
                    try
                    {
                        var baseTimestamp = _timeProvider.GetUnixTimeMilliseconds();
                        var baseOffset = log.NextOffset;

                        for (int m = 0; m < partitionBatch.Messages.Count; m++)
                        {
                            var msg = partitionBatch.Messages[m];
                            messages.Add(new Message
                            {
                                Offset = baseOffset + m,
                                Timestamp = baseTimestamp,
                                Key = msg.Key,
                                Value = msg.Value,
                                Headers = msg.Headers
                            });
                        }

                        // Use pooled serialization for zero-allocation hot path
                        var (recordBatch, recordBatchLength) = _recordBatchSerializer.SerializeMessagesPooled(messages);
                        try
                        {
                            // Trusted: serializer-fresh CRC — see HandleProduceAsync (#85).
                            var actualBaseOffset = await _logManager.AppendBatchAsync(
                                topicPartition, recordBatch.AsMemory(0, recordBatchLength), BatchCrcMode.Trusted, cancellationToken);
                            writer.Write((short)SurgewaveErrorCode.None);
                            writer.Write(actualBaseOffset);
                        }
                        finally
                        {
                            ArrayPool<byte>.Shared.Return(recordBatch);
                        }
                    }
                    finally
                    {
                        ListPool<Message>.Return(messages);
                    }
                }
            }

            await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.ProduceAck,
                SurgewaveErrorCode.None, writer.AsMemory(), cancellationToken);
        }
        finally
        {
            // Return pooled lists
            ReturnParsedBatchToPool(parsedBatch);
        }
    }

    /// <summary>
    /// Returns all pooled lists from parsed batch back to pool
    /// </summary>
    private static void ReturnParsedBatchToPool(List<ParsedTopicBatch> parsedBatch)
    {
        foreach (var topicBatch in parsedBatch)
        {
            foreach (var partitionBatch in topicBatch.Partitions)
            {
                ListPool<ParsedMessage>.Return(partitionBatch.Messages);
            }
            ListPool<ParsedPartitionBatch>.Return(topicBatch.Partitions);
        }
        ListPool<ParsedTopicBatch>.Return(parsedBatch);
    }

    private record struct ParsedMessage(ReadOnlyMemory<byte> Key, ReadOnlyMemory<byte> Value, ReadOnlyMemory<byte> Headers);
    private record struct ParsedPartitionBatch(int Partition, List<ParsedMessage> Messages);
    private record struct ParsedTopicBatch(string Topic, List<ParsedPartitionBatch> Partitions);

    // String interning cache for topic names to avoid repeated allocations. Byte-verifying: a
    // 32-bit hash collision returns the correct (freshly decoded) name instead of the wrong topic (#73).
    private static readonly Utf8StringInternCache _topicNameCache = new(maxEntries: 10_000, maxByteLength: 256);

    private static List<ParsedTopicBatch> ParseProduceBatch(ReadOnlyMemory<byte> payload)
    {
        var span = payload.Span;
        var position = 0;

        var topicLength = BinaryPrimitives.ReadInt16BigEndian(span[position..]);
        position += 2;

        // Use interned topic name to avoid repeated string allocations (byte-verifying cache, #73)
        var topic = topicLength > 0
            ? _topicNameCache.GetOrAdd(span.Slice(position, topicLength))
            : string.Empty;
        position += topicLength > 0 ? topicLength : 0;

        var partition = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
        position += 4;

        var messageCount = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
        position += 4;

        // Use pooled list to reduce GC pressure
        var messages = ListPool<ParsedMessage>.Rent(messageCount);
        for (int m = 0; m < messageCount; m++)
        {
            var keyLength = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
            position += 4;

            ReadOnlyMemory<byte> key = keyLength > 0 ? payload.Slice(position, keyLength) : ReadOnlyMemory<byte>.Empty;
            position += keyLength > 0 ? keyLength : 0;

            var valueLength = BinaryPrimitives.ReadInt32BigEndian(span[position..]);
            position += 4;
            var value = valueLength > 0 ? payload.Slice(position, valueLength) : ReadOnlyMemory<byte>.Empty;
            position += valueLength > 0 ? valueLength : 0;

            var headersStart = position;
            // Length only — see HandleProduceAsync: Decode's dictionary would be thrown away (#83).
            var headerBytes = NativeMessageHeaderCodec.GetBlockLength(span[headersStart..]);
            var headers = headerBytes > 0
                ? payload.Slice(headersStart, headerBytes)
                : ReadOnlyMemory<byte>.Empty;
            position += headerBytes;

            messages.Add(new ParsedMessage(key, value, headers));
        }

        // Use pooled lists for partitions and topics
        var partitions = ListPool<ParsedPartitionBatch>.Rent(1);
        partitions.Add(new ParsedPartitionBatch(partition, messages));

        var topics = ListPool<ParsedTopicBatch>.Rent(1);
        topics.Add(new ParsedTopicBatch(topic, partitions));
        return topics;
    }

    private async Task HandleFetchAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);

        var topic = reader.ReadString();
        var partition = reader.ReadInt32();
        var offset = reader.ReadInt64();
        var maxBytes = reader.ReadInt32();

        // Read optional maxWaitMs parameter for long-polling (default 5000ms if not provided)
        var maxWaitMs = reader.Remaining >= 4 ? reader.ReadInt32() : 5000;

        // Optional too: whether records of transactions that are not committed are held back (#44).
        var readCommitted = reader.Remaining >= 1 && reader.ReadUInt8() == 1;

        if (string.IsNullOrEmpty(topic))
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.InvalidRequest, "Topic name required", cancellationToken);
            return;
        }

        // Auto-create topic if enabled (same as Produce behavior)
        var topicMetadata = _logManager.GetTopicMetadata(topic);
        if (topicMetadata == null)
        {
            if (IsTheClustersAndLedElsewhere(topic, partition))
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.NotLeader, $"Another broker leads {topic}-{partition}", cancellationToken);
                return;
            }

            if (_config.AutoCreateTopics)
            {
                _logger.LogInformation("Auto-creating topic {Topic} on fetch with {Partitions} partitions", topic, _config.DefaultNumPartitions);
                topicMetadata = await AutoCreateAsync(topic, cancellationToken);
                if (topicMetadata == null)
                {
                    await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                        SurgewaveErrorCode.NotLeader, $"{topic} has not reached this broker", cancellationToken);
                    return;
                }
            }
            else
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.TopicNotFound, $"Topic not found: {topic}", cancellationToken);
                return;
            }
        }

        if (partition < 0 || partition >= topicMetadata.PartitionCount)
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.PartitionNotFound, $"Partition not found: {partition}", cancellationToken);
            return;
        }

        var topicPartition = new TopicPartition { Topic = topic, Partition = partition };

        // As for produce (#162): a fetch at the high watermark of an offline partition would otherwise wait and answer
        // nothing, and the consumer would stay on this broker.
        if (_logManager.IsLogDirOffline(topicPartition))
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.NotLeader, $"The log directory of {topicPartition} is offline", cancellationToken);
            return;
        }

        if (HasNoReplicaHere(topicPartition))
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.NotLeader, $"Another broker leads {topicPartition}", cancellationToken);
            return;
        }

        var log = _logManager.GetOrCreateLog(topicPartition);

        // A read whose records are all kept from the consumer, transaction markers say, is gone on from: answered with
        // nothing, the consumer would ask for the same offset again and never get past them.
        var deadline = DateTime.UtcNow.AddMilliseconds(maxWaitMs);
        var position = offset;
        while (true)
        {
            var remainingMs = Math.Max(0, (int)(deadline - DateTime.UtcNow).TotalMilliseconds);

            // The retention has overtaken the consumer: it goes on with the oldest record there is.
            position = Math.Max(position, log.LogStartOffset);

            // The read borrows the storage lease instead of copying the payload into a fresh array
            // (#78). The lease is released as soon as the re-framing below has copied everything into
            // the pooled writer — deliberately NOT held across the socket write: with the File engine
            // that lease can own a memory-mapped view, and a mapped view pins its segment file on
            // Windows, where retention then cannot delete it (File.Delete fails with
            // ERROR_USER_MAPPED_FILE). Holding it across a backpressured write to a slow consumer would
            // stretch that window over the whole response.
            BigEndianWriter writer;
            FetchProgress progress;
            using (var read = await FetchWithLongPollAsync(context, topicPartition, log, position, maxBytes, remainingMs, cancellationToken))
            {
                writer = ReframeFetchResponse(read, topicPartition, log.HighWatermark, position, readCommitted, out progress);
            }

            using (writer)
            {
                var goOn = progress.NextOffset > position
                    || (progress.AwaitsOutcome && remainingMs > 0 && !context.WaitsOver.IsCancellationRequested);
                if (progress.MessageCount > 0 || !goOn)
                {
                    await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.FetchResponse,
                        SurgewaveErrorCode.None, writer.AsMemory(), cancellationToken);
                    return;
                }
            }

            if (progress.NextOffset == position)
                await WaitForOutcomeAsync(context, log, remainingMs, cancellationToken);
            position = progress.NextOffset;
        }
    }

    /// <summary>
    /// Waits for the transaction that holds a read_committed fetch back. Its marker is a record of this partition; the
    /// wait is short because the outcome is noted only after the marker has been written.
    /// </summary>
    private static async Task WaitForOutcomeAsync(
        NativeRequestContext context, IPartitionLog log, int remainingMs, CancellationToken cancellationToken)
    {
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, context.WaitsOver);
        try
        {
            await log.WaitForDataAsync(log.HighWatermark, TimeSpan.FromMilliseconds(Math.Min(remainingMs, 50)), waiting.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // Answered with what there is.
        }
    }

    /// <summary>
    /// How far a fetch response got. The consumer goes on after the last batch read, whether or not its records were
    /// for it. <c>AwaitsOutcome</c> says that a transaction still running holds back what comes next.
    /// </summary>
    private readonly record struct FetchProgress(int MessageCount, long NextOffset, bool AwaitsOutcome);

    /// <summary>
    /// Re-frames the borrowed batches into a pooled writer: the native wire writes fixed-width
    /// int32/int64 where the stored Kafka batch uses varints, so the bytes have to be transformed
    /// rather than forwarded.
    ///
    /// <para>Split out so the storage lease's scope is a <c>using</c> block the eye can check: once
    /// this returns, everything the response needs lives in the writer, and the caller may release
    /// the lease before touching the socket.</para>
    /// </summary>
    private BigEndianWriter ReframeFetchResponse(
        in ContiguousBatchRead read, TopicPartition topicPartition, long highWatermark, long offset, bool readCommitted,
        out FetchProgress progress)
    {
        var data = read.Data;
        var batchOffsets = read.BatchOffsets;

        // Pre-size for the native re-framing: it writes fixed int32/int64 fields where Kafka used
        // varints, so the output is LARGER than the input for small records — "data.Length + 128"
        // guaranteed a grow+copy of the whole response (#83). 24 bytes/record upper-bounds the
        // fixed-field delta; the 61-byte batch header is not copied and credits header expansion.
        var dataSpan = data.Span;
        var estimatedRecords = 0;
        for (int i = 0; i < batchOffsets.Count; i++)
        {
            var start = batchOffsets[i];
            var end = i + 1 < batchOffsets.Count ? batchOffsets[i + 1] : data.Length;
            estimatedRecords += RecordBatchStreamer.PeekRecordCount(dataSpan.Slice(start, end - start));
        }

        // Use pooled writer for zero-allocation fetch path (Dispose returns to pool)
        var writer = BigEndianWriter.Rent(20 + data.Length + estimatedRecords * 24);
        try
        {
            writer.Write(highWatermark);
            var countPosition = writer.Length;
            writer.Write(0); // Placeholder for message count

            var transactions = readCommitted ? _transactions?.TransactionIndex : null;
            var lastStableOffset = transactions?.GetLastStableOffset(topicPartition, highWatermark) ?? long.MaxValue;
            var nextOffset = offset;
            var awaitsOutcome = false;
            var totalMessageCount = 0;
            for (int i = 0; i < batchOffsets.Count; i++)
            {
                var batchStart = batchOffsets[i];
                var batchEnd = i + 1 < batchOffsets.Count ? batchOffsets[i + 1] : data.Length;
                var batchSpan = dataSpan.Slice(batchStart, batchEnd - batchStart);

                try
                {
                    var baseOffset = BinaryPrimitives.ReadInt64BigEndian(batchSpan);
                    if (baseOffset >= lastStableOffset)
                    {
                        awaitsOutcome = true;
                        break;
                    }

                    // A transaction's marker is no record of the topic, and the records of an aborted transaction are
                    // none for a consumer that reads committed ones only.
                    var hidden = CompressionCodec.IsControlBatch(batchSpan)
                        || transactions?.IsBatchAborted(topicPartition, TransactionalBatches.TransactionalProducerOf(batchSpan), baseOffset) == true;
                    if (!hidden)
                        totalMessageCount += RecordBatchStreamer.StreamBatchRawToWriter(batchSpan, writer);
                    nextOffset = Math.Max(nextOffset, RecordBatchStreamer.NextOffset(batchSpan));
                }
                catch (Exception ex)
                {
                    // Only log if warning level is enabled (avoid allocation when disabled)
                    if (_logger.IsEnabled(LogLevel.Warning))
                    {
                        _logger.LogWarning(ex, "Failed to parse record batch at offset {BatchIndex}", i);
                    }
                }
            }

            writer.PatchInt32(countPosition, totalMessageCount);

            // After the messages, where a client that does not know it does not look.
            writer.Write(nextOffset);
            progress = new FetchProgress(totalMessageCount, nextOffset, awaitsOutcome);
            return writer;
        }
        catch
        {
            // The rent must not escape a failed re-framing — nobody downstream will see it.
            writer.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Reads the partition, long-polling until data arrives, the deadline passes, or the connection's waits are over
    /// (<see cref="NativeRequestContext.WaitsOver"/>). Each retry disposes the empty read before taking the next one,
    /// so at most one storage lease is held at a time (#78).
    /// </summary>
    private async ValueTask<ContiguousBatchRead> FetchWithLongPollAsync(
        NativeRequestContext context,
        TopicPartition topicPartition,
        IPartitionLog log,
        long offset,
        int maxBytes,
        int maxWaitMs,
        CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(maxWaitMs);
        var read = await _logManager.ReadContiguousAsync(topicPartition, offset, maxBytes, cancellationToken);
        if (read.Data.Length > 0 || maxWaitMs <= 0)
            return read;

        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, context.WaitsOver);
        while (read.Data.Length == 0 && DateTime.UtcNow < deadline && !waiting.IsCancellationRequested)
        {
            var remainingMs = (int)(deadline - DateTime.UtcNow).TotalMilliseconds;
            if (remainingMs <= 0) break;

            try
            {
                await log.WaitForDataAsync(offset, TimeSpan.FromMilliseconds(Math.Min(remainingMs, 1000)), waiting.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                break;
            }

            // Re-read regardless of whether WaitForDataAsync returned true
            // (handles race conditions where data arrived but notification was missed)
            read.Dispose();
            offset = Math.Max(offset, log.LogStartOffset);
            read = await _logManager.ReadContiguousAsync(topicPartition, offset, maxBytes, cancellationToken);
        }

        // The broker stopping ends the wait as well, and is not answered as "nothing yet".
        cancellationToken.ThrowIfCancellationRequested();
        return read;
    }

    // How long a question for the end of a partition waits for the followers of its new leader.
    private const int EndKnownWaitMs = 5000;

    private async Task HandleListOffsetsAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);

        var topic = reader.ReadString();
        var partition = reader.ReadInt32();
        var timestamp = reader.ReadInt64();

        // Auto-create topic if enabled (same as Produce behavior)
        var topicMetadata = _logManager.GetTopicMetadata(topic!);
        if (topicMetadata == null)
        {
            if (IsTheClustersAndLedElsewhere(topic!, partition))
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.NotLeader, $"Another broker leads {topic}-{partition}", cancellationToken);
                return;
            }

            if (_config.AutoCreateTopics)
            {
                _logger.LogInformation("Auto-creating topic {Topic} on ListOffsets with {Partitions} partitions", topic, _config.DefaultNumPartitions);
                topicMetadata = await AutoCreateAsync(topic!, cancellationToken);
                if (topicMetadata == null)
                {
                    await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                        SurgewaveErrorCode.NotLeader, $"{topic} has not reached this broker", cancellationToken);
                    return;
                }
            }
            else
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.TopicNotFound, $"Topic not found: {topic}", cancellationToken);
                return;
            }
        }

        if (partition < 0 || partition >= topicMetadata.PartitionCount)
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.PartitionNotFound, $"Partition not found: {partition}", cancellationToken);
            return;
        }

        var topicPartition = new TopicPartition { Topic = topic!, Partition = partition };

        // The leader's to say, as in Kafka: a replica knows the end of what it has copied, not the end.
        if (IsTheClustersAndLedElsewhere(topicPartition.Topic, partition))
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.NotLeader, $"Another broker leads {topicPartition}", cancellationToken);
            return;
        }

        var log = _logManager.GetOrCreateLog(topicPartition);

        // A new leader that has not heard from its followers: what it can tell may be behind what the consumer has read
        // already, and one that starts at the end would read that again.
        var giveUp = Environment.TickCount64 + EndKnownWaitMs;
        while (timestamp == -1 && !log.IsHighWatermarkKnown)
        {
            if (Environment.TickCount64 >= giveUp)
            {
                await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                    SurgewaveErrorCode.NotLeader, $"The new leader of {topicPartition} does not know its end yet", cancellationToken);
                return;
            }

            await log.WaitForDataAsync(log.HighWatermark, TimeSpan.FromMilliseconds(100), cancellationToken);
        }

        long offset = timestamp switch
        {
            -1 => log.HighWatermark,
            -2 => log.LogStartOffset,
            _ => log.FindOffsetByTimestamp(timestamp) ?? log.HighWatermark
        };

        // Use pooled buffer to avoid allocation
        var responsePayload = ArrayPool<byte>.Shared.Rent(8);
        try
        {
            BinaryPrimitives.WriteInt64BigEndian(responsePayload, offset);
            await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.ListOffsets,
                SurgewaveErrorCode.None, responsePayload.AsMemory(0, 8), cancellationToken);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(responsePayload);
        }
    }

    private async Task HandleCommitOffsetAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        var groupId = reader.ReadString() ?? "";
        var memberId = reader.ReadString() ?? "";
        var generationId = reader.ReadInt32();
        var topic = reader.ReadString() ?? "";
        var partition = reader.ReadInt32();
        var offset = reader.ReadInt64();

        var result = await _groupCoordinator.CommitOffsetAsync(groupId, memberId, generationId, topic, partition, offset, null, cancellationToken);

        using var writer = new BigEndianWriter();
        writer.Write((ushort)result.ErrorCode);

        await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.CommitOffset,
            (SurgewaveErrorCode)result.ErrorCode, writer.AsMemory(), cancellationToken);
    }

    private async Task HandleFetchOffsetAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        var groupId = reader.ReadString() ?? "";
        var topic = reader.ReadString() ?? "";
        var partition = reader.ReadInt32();
        var requireStable = reader.Remaining > 0 && reader.ReadUInt8() == 1;

        var result = _groupCoordinator.FetchOffset(groupId, topic, partition, requireStable);

        using var writer = new BigEndianWriter();
        writer.Write((ushort)result.ErrorCode);
        writer.Write(result.Offset);

        await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.FetchOffset,
            (SurgewaveErrorCode)result.ErrorCode, writer.AsMemory(), cancellationToken);
    }

    private async Task HandleNackAsync(NativeRequestContext context, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        var reader = new SurgewavePayloadReader(payload.Span);

        var topic = reader.ReadString() ?? "";
        var partition = reader.ReadInt32();
        var offset = reader.ReadInt64();

        if (_dlqManager == null)
        {
            await context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode,
                SurgewaveErrorCode.InvalidRequest, "Broker DLQ is not enabled", cancellationToken);
            return;
        }

        var routedToDlq = await _dlqManager.HandleNackAsync(topic, partition, offset, cancellationToken);
        var retryCount = _dlqManager.GetRetryCount(topic, partition, offset);

        using var writer = new BigEndianWriter();
        writer.Write((byte)(routedToDlq ? 1 : 0));
        writer.Write(retryCount);

        await context.SendResponseAsync(context.Header.RequestId, SurgewaveOpCode.NackAck,
            SurgewaveErrorCode.None, writer.AsMemory(), cancellationToken);
    }
}
