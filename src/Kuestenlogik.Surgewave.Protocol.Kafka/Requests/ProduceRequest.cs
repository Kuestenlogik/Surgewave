using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka Produce request (v3-11, v12-13 for Kafka 4.0)
/// v12: Transaction V2 protocol support
/// v13: Uses TopicId (UUID) instead of topic name
/// </summary>
public sealed class ProduceRequest : KafkaRequest
{
    /// <summary>Transactional ID (v3+), null if not transactional</summary>
    public string? TransactionalId { get; init; }

    /// <summary>Which replicas confirm the write: 0 none, 1 the leader, -1 all that are in sync.</summary>
    public required short RequiredAcks { get; init; }

    /// <summary>The timeout to await a response in milliseconds.</summary>
    public required int TimeoutMs { get; init; }

    /// <summary>Each topic to produce to.</summary>
    public required List<TopicProduceData> TopicData { get; init; }

    /// <summary>A topic, as the request carries it.</summary>
    public sealed class TopicProduceData
    {
        /// <summary>Topic name (v0-12)</summary>
        public string? Name { get; init; }
        /// <summary>Topic ID (v13+)</summary>
        public Guid TopicId { get; init; }

        /// <summary>Each partition to produce to.</summary>
        public required List<PartitionProduceData> PartitionData { get; init; }
    }

    /// <summary>A partition, as the request carries it.</summary>
    public sealed class PartitionProduceData
    {
        /// <summary>The partition index.</summary>
        public required int Index { get; init; }
        /// <summary>
        /// Raw Kafka RecordBatch bytes. When parsed from a pooled request buffer via
        /// the zero-copy path, this is a <see cref="ReadOnlyMemory{T}"/> slice into
        /// the pooled array — no allocation, no copy. The memory is valid until
        /// <c>ProcessKafkaRequestsAsync</c> returns the buffer to the pool.
        /// </summary>
        public required ReadOnlyMemory<byte> Records { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 9;
        bool usesTopicId = ApiVersion >= 13;

        // Header
        WriteHeader(writer);

        // TransactionalId (v3+)
        if (ApiVersion >= 3)
        {
            if (isFlexible)
                writer.WriteCompactString(TransactionalId);
            else
                writer.WriteString(TransactionalId);
        }

        // Body
        writer.WriteInt16(RequiredAcks);
        writer.WriteInt32(TimeoutMs);

        // Topic data
        if (isFlexible)
            writer.WriteVarInt(TopicData.Count + 1);
        else
            writer.WriteInt32(TopicData.Count);

        foreach (var topic in TopicData)
        {
            if (usesTopicId)
            {
                writer.WriteUuid(topic.TopicId);
            }
            else if (isFlexible)
            {
                writer.WriteCompactString(topic.Name);
            }
            else
            {
                writer.WriteString(topic.Name);
            }

            // Partitions
            if (isFlexible)
                writer.WriteVarInt(topic.PartitionData.Count + 1);
            else
                writer.WriteInt32(topic.PartitionData.Count);

            foreach (var partition in topic.PartitionData)
            {
                writer.WriteInt32(partition.Index);

                if (isFlexible)
                {
                    writer.WriteVarInt(partition.Records.Length + 1);
                    writer.WriteRaw(partition.Records.Span);
                    writer.WriteVarInt(0); // Partition tagged fields
                }
                else
                {
                    writer.WriteInt32(partition.Records.Length);
                    writer.WriteRaw(partition.Records.Span);
                }
            }

            // Topic tagged fields
            if (isFlexible)
                writer.WriteVarInt(0);
        }

        // Body tagged fields
        if (isFlexible)
            writer.WriteVarInt(0);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static ProduceRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        // Zero-copy: reuse the underlying MemoryStream buffer directly instead of
        // copying all remaining bytes into a new array. The buffer is owned by the
        // pooled request read pipeline (ReadRequestRetainingBufferAsync) and lives
        // until the finally block in ProcessKafkaRequestsAsync returns it to the pool.
        var stream = (System.IO.MemoryStream)reader.BaseStream;
        var position = (int)stream.Position;
        var remainingSize = (int)(stream.Length - position);
        KafkaProtocolReader protocolReader;
        if (stream.TryGetBuffer(out var segment))
        {
            // Fast path: direct view into the stream's internal buffer — no copy.
            protocolReader = new KafkaProtocolReader(segment.Array!, segment.Offset + position, remainingSize);
        }
        else
        {
            // Fallback for non-exposable MemoryStreams (shouldn't happen in production).
            var remainingBytes = reader.ReadBytes(remainingSize);
            protocolReader = new KafkaProtocolReader(remainingBytes);
        }

        return ReadFrom(protocolReader, apiVersion, correlationId, clientId);
    }

    /// <summary>
    /// Hot-path overload: parses straight out of the caller's (pooled) request buffer.
    /// The Records slices point into that buffer and stay valid until the read pipeline
    /// returns it to the pool.
    /// </summary>
    public static ProduceRequest ReadFrom(KafkaProtocolReader protocolReader, short apiVersion, int correlationId, string clientId)
    {
        // Produce v9+ uses flexible format (COMPACT_ARRAY + COMPACT_STRING)
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.Produce, apiVersion);
        bool usesTopicId = apiVersion >= 13;

        // TransactionalId (v3+, nullable)
        string? transactionalId = null;
        if (apiVersion >= ProtocolVersions.Features.Produce.TransactionalIdVersion)
        {
            transactionalId = isFlexible ? protocolReader.ReadCompactString() : protocolReader.ReadString();
        }

        // Acks (int16)
        var requiredAcks = protocolReader.ReadInt16();

        // TimeoutMs (int32)
        var timeoutMs = protocolReader.ReadInt32();

        // TopicData
        var topicCount = isFlexible ? protocolReader.ReadVarInt() - 1 : protocolReader.ReadInt32();
        // Clamped: a corrupt/hostile count must not turn into a huge pre-allocation. Real requests
        // are far below the cap, so they still get an exact-size list.
        var topicData = new List<TopicProduceData>(Math.Clamp(topicCount, 0, 1024));

        for (int i = 0; i < topicCount; i++)
        {
            string? topicName = null;
            Guid topicId = Guid.Empty;

            if (usesTopicId)
            {
                topicId = protocolReader.ReadUuid();
            }
            else if (isFlexible)
            {
                topicName = protocolReader.ReadCompactString();
            }
            else
            {
                topicName = protocolReader.ReadString();
            }

            // Partitions
            var partitionCount = isFlexible ? protocolReader.ReadVarInt() - 1 : protocolReader.ReadInt32();
            var partitions = new List<PartitionProduceData>(Math.Clamp(partitionCount, 0, 1024));

            for (int j = 0; j < partitionCount; j++)
            {
                var partition = protocolReader.ReadInt32();

                // RecordSet — zero-copy: return a Memory<byte> slice into the pooled
                // request buffer instead of allocating + copying. The memory is valid
                // until ProcessKafkaRequestsAsync returns the buffer to the pool.
                ReadOnlyMemory<byte> recordBatch;
                if (isFlexible)
                {
                    recordBatch = protocolReader.ReadCompactBytesMemory();

                    // Tagged fields for partition
                    var partitionTagCount = protocolReader.ReadVarInt();
                    for (int k = 0; k < partitionTagCount; k++)
                    {
                        var tag = protocolReader.ReadVarInt();
                        var size = protocolReader.ReadVarInt();
                        protocolReader.Skip(size);
                    }
                }
                else
                {
                    var batchSize = protocolReader.ReadInt32();
                    recordBatch = protocolReader.ReadBytesFixedMemory(batchSize);
                }

                partitions.Add(new PartitionProduceData
                {
                    Index = partition,
                    Records = recordBatch
                });
            }

            // Tagged fields for topic
            if (isFlexible)
            {
                var topicTagCount = protocolReader.ReadVarInt();
                for (int k = 0; k < topicTagCount; k++)
                {
                    var tag = protocolReader.ReadVarInt();
                    var size = protocolReader.ReadVarInt();
                    protocolReader.Skip(size);
                }
            }

            topicData.Add(new TopicProduceData
            {
                Name = topicName,
                TopicId = topicId,
                PartitionData = partitions
            });
        }

        // Tagged fields for request body
        if (isFlexible)
        {
            var tagCount = protocolReader.ReadVarInt();
            for (int i = 0; i < tagCount; i++)
            {
                var tag = protocolReader.ReadVarInt();
                var size = protocolReader.ReadVarInt();
                protocolReader.Skip(size);
            }
        }

        return new ProduceRequest
        {
            ApiKey = ApiKey.Produce,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            TransactionalId = transactionalId,
            RequiredAcks = requiredAcks,
            TimeoutMs = timeoutMs,
            TopicData = topicData
        };
    }

}

/// <summary>
/// Kafka Produce response (v3-11, v12-13 for Kafka 4.0)
/// v10+: NodeEndpoints tagged field support
/// v12: Transaction V2 protocol support
/// v13: Uses TopicId (UUID) instead of topic name
/// </summary>
public sealed class ProduceResponse : KafkaResponse
{
    /// <summary>Each produce response.</summary>
    public required List<TopicProduceResponse> Responses { get; init; }

    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public required int ThrottleTimeMs { get; init; }

    /// <summary>
    /// Broker endpoint information for direct connections (v10+ tagged field).
    /// Allows clients to connect directly to partition leaders.
    /// </summary>
    public List<NodeEndpoint>? NodeEndpoints { get; init; }

    /// <summary>
    /// Read a Produce response the way a client receives it (#236). <paramref name="body"/> is
    /// everything after the correlation id. Non-flexible versions only (v0-8): the Kafka wire
    /// client sends v3, and a flexible reader would be untested code.
    /// </summary>
    public static ProduceResponse ReadFrom(ReadOnlySpan<byte> body, short apiVersion, int correlationId)
    {
        if (apiVersion >= 9)
        {
            throw new NotSupportedException($"Reading a flexible Produce response (v{apiVersion}) is not implemented.");
        }

        var reader = new KafkaProtocolReader(body.ToArray());
        var topicCount = reader.ReadInt32();
        var responses = new List<TopicProduceResponse>(Math.Max(0, topicCount));
        for (var t = 0; t < topicCount; t++)
        {
            var name = reader.ReadString();
            var partitionCount = reader.ReadInt32();
            var partitions = new List<PartitionProduceResponse>(Math.Max(0, partitionCount));
            for (var p = 0; p < partitionCount; p++)
            {
                var index = reader.ReadInt32();
                var errorCode = (ErrorCode)reader.ReadInt16();
                var baseOffset = reader.ReadInt64();
                var logAppendTimeMs = apiVersion >= 2 ? reader.ReadInt64() : -1;
                var logStartOffset = apiVersion >= 5 ? reader.ReadInt64() : -1;
                if (apiVersion >= 8)
                {
                    // RecordErrors: [batch_index int32, batch_index_error_message nullable string]
                    var recordErrors = reader.ReadInt32();
                    for (var e = 0; e < recordErrors; e++)
                    {
                        reader.ReadInt32();
                        reader.ReadString();
                    }
                    reader.ReadString(); // ErrorMessage
                }
                partitions.Add(new PartitionProduceResponse
                {
                    Index = index,
                    ErrorCode = errorCode,
                    BaseOffset = baseOffset,
                    LogAppendTimeMs = logAppendTimeMs,
                    LogStartOffset = logStartOffset,
                });
            }
            responses.Add(new TopicProduceResponse { Name = name, PartitionResponses = partitions });
        }
        var throttleTimeMs = apiVersion >= 1 ? reader.ReadInt32() : 0;

        return new ProduceResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            Responses = responses,
            ThrottleTimeMs = throttleTimeMs,
        };
    }

    /// <summary>A topic and its outcome, as the response carries it.</summary>
    public sealed class TopicProduceResponse
    {
        /// <summary>Topic name (v0-12)</summary>
        public string? Name { get; init; }
        /// <summary>Topic ID (v13+)</summary>
        public Guid TopicId { get; init; }

        /// <summary>Each partition that we produced to within the topic.</summary>
        public required List<PartitionProduceResponse> PartitionResponses { get; init; }
    }

    /// <summary>A partition and its outcome, as the response carries it.</summary>
    public sealed class PartitionProduceResponse
    {
        /// <summary>The partition index.</summary>
        public required int Index { get; init; }

        /// <summary>The error code, or 0 if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The base offset.</summary>
        public required long BaseOffset { get; init; }

        /// <summary>
        /// The timestamp returned by broker after appending the messages. If CreateTime is used for the topic, the
        /// timestamp will be -1. If LogAppendTime is used for the topic, the timestamp will be the broker local time
        /// when the messages are appended.
        /// </summary>
        public long LogAppendTimeMs { get; init; } = -1;

        /// <summary>The log start offset.</summary>
        public long LogStartOffset { get; init; } = -1;

        /// <summary>
        /// The records of the batch that were refused (v8+): the index of each in the batch and why. Empty where the
        /// batch was taken or refused as a whole.
        /// </summary>
        public IReadOnlyList<(int BatchIndex, string? Message)> RecordErrors { get; init; } = [];

        /// <summary>Why the batch was refused, in words (v8+); null where it was taken.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>
        /// Current leader information for this partition (v10+ tagged field).
        /// Allows clients to refresh metadata more efficiently on NOT_LEADER_OR_FOLLOWER errors.
        /// </summary>
        public LeaderInfo? CurrentLeader { get; init; }
    }

    /// <summary>
    /// Leader information for a partition.
    /// </summary>
    public sealed class LeaderInfo
    {
        /// <summary>The ID of the current leader, or -1 if unknown.</summary>
        public required int LeaderId { get; init; }
        /// <summary>The latest known leader epoch.</summary>
        public required int LeaderEpoch { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        // Response Header
        writer.WriteInt32(CorrelationId);

        bool isFlexible = ApiVersion >= 9;
        bool usesTopicId = ApiVersion >= 13;

        if (isFlexible)
        {
            writer.WriteVarInt(0); // Response header tagged fields (empty)
        }

        // Responses
        if (isFlexible)
        {
            writer.WriteVarInt(Responses.Count + 1);
        }
        else
        {
            writer.WriteInt32(Responses.Count);
        }

        foreach (var topicResponse in Responses)
        {
            if (usesTopicId)
            {
                writer.WriteUuid(topicResponse.TopicId);
            }
            else if (isFlexible)
            {
                writer.WriteCompactString(topicResponse.Name);
            }
            else
            {
                writer.WriteString(topicResponse.Name);
            }

            // Partitions
            if (isFlexible)
            {
                writer.WriteVarInt(topicResponse.PartitionResponses.Count + 1);
            }
            else
            {
                writer.WriteInt32(topicResponse.PartitionResponses.Count);
            }

            foreach (var partition in topicResponse.PartitionResponses)
            {
                writer.WriteInt32(partition.Index);
                writer.WriteInt16((short)partition.ErrorCode);
                writer.WriteInt64(partition.BaseOffset);

                // LogAppendTimeMs (v2+)
                if (ApiVersion >= 2)
                {
                    writer.WriteInt64(partition.LogAppendTimeMs);
                }

                // LogStartOffset (v5+)
                if (ApiVersion >= 5)
                {
                    writer.WriteInt64(partition.LogStartOffset);
                }

                // RecordErrors (v8+)
                if (ApiVersion >= 8)
                {
                    if (isFlexible)
                    {
                        writer.WriteVarInt(partition.RecordErrors.Count + 1);
                    }
                    else
                    {
                        writer.WriteInt32(partition.RecordErrors.Count);
                    }

                    foreach (var (batchIndex, message) in partition.RecordErrors)
                    {
                        writer.WriteInt32(batchIndex);
                        if (isFlexible)
                        {
                            writer.WriteCompactString(message);
                            writer.WriteVarInt(0); // Tagged fields
                        }
                        else
                        {
                            writer.WriteString(message);
                        }
                    }
                }

                // ErrorMessage (v8+)
                if (ApiVersion >= 8)
                {
                    if (isFlexible)
                    {
                        writer.WriteCompactString(partition.ErrorMessage);
                    }
                    else
                    {
                        writer.WriteString(partition.ErrorMessage);
                    }
                }

                // Partition tagged fields (v10+: CurrentLeader = tag 0)
                if (isFlexible)
                {
                    if (ApiVersion >= 10 && partition.CurrentLeader != null)
                    {
                        writer.WriteVarInt(1); // 1 tagged field
                        writer.WriteVarInt(0); // Tag 0 = CurrentLeader

                        // CurrentLeader: LeaderId (int32) + LeaderEpoch (int32) + no nested tags
                        using var leaderWriter = new KafkaProtocolWriter(16);
                        leaderWriter.WriteInt32(partition.CurrentLeader.LeaderId);
                        leaderWriter.WriteInt32(partition.CurrentLeader.LeaderEpoch);
                        leaderWriter.WriteVarInt(0); // No nested tagged fields

                        var leaderSpan = leaderWriter.WrittenSpan;
                        writer.WriteVarInt(leaderSpan.Length);
                        writer.WriteRaw(leaderSpan);
                    }
                    else
                    {
                        writer.WriteVarInt(0);
                    }
                }
            }

            // Topic tagged fields
            if (isFlexible)
            {
                writer.WriteVarInt(0);
            }
        }

        // ThrottleTimeMs (v1+)
        if (ApiVersion >= 1)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }

        // Response body tagged fields (flexible only)
        // Tag 0 = NodeEndpoints (v10+)
        if (isFlexible)
        {
            if (ApiVersion >= 10 && NodeEndpoints is { Count: > 0 })
            {
                // Write tag 0 = NodeEndpoints
                writer.WriteVarInt(1); // 1 tagged field
                writer.WriteVarInt(0); // Tag 0

                // Calculate field size for NodeEndpoints
                using var sizeWriter = new KafkaProtocolWriter(256);
                sizeWriter.WriteVarInt(NodeEndpoints.Count + 1);
                foreach (var endpoint in NodeEndpoints)
                {
                    sizeWriter.WriteInt32(endpoint.NodeId);
                    sizeWriter.WriteCompactString(endpoint.Host);
                    sizeWriter.WriteInt32(endpoint.Port);
                    sizeWriter.WriteCompactString(endpoint.Rack); // Nullable compact string
                    sizeWriter.WriteVarInt(0); // No endpoint tagged fields
                }
                var endpointsSpan = sizeWriter.WrittenSpan;
                writer.WriteVarInt(endpointsSpan.Length);
                writer.WriteRaw(endpointsSpan);
            }
            else
            {
                writer.WriteVarInt(0);
            }
        }
    }
}
