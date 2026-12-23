namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// ListOffsets request - Get the offset for a given timestamp
/// Kafka 4.0 supports versions 1-11. Version 0 was removed.
///
/// Version history:
/// - v1: Removes MaxNumOffsets, returns single offset
/// - v2: Adds isolation level for transactional reads
/// - v4: Adds current leader epoch for fencing
/// - v6: Enables flexible versions
/// - v7: Enables listing by max timestamp (KIP-734)
/// - v8: Enables listing by local log start offset (KIP-405 tiered storage)
/// - v9: Enables listing by last tiered offset (KIP-1005)
/// - v10: Adds TimeoutMs for async remote storage (KIP-1075)
/// - v11: Enables listing by earliest pending upload offset (KIP-1023)
/// </summary>
public sealed class ListOffsetsRequest : KafkaRequest
{
    /// <summary>Special timestamp constants for offset queries</summary>
    public static class TimestampType
    {
        /// <summary>Get the latest offset (log end offset or stable offset based on isolation level)</summary>
        public const long Latest = -1;
        /// <summary>Get the earliest offset (log start offset)</summary>
        public const long Earliest = -2;
        /// <summary>Get the offset with max timestamp (v7+, KIP-734)</summary>
        public const long MaxTimestamp = -3;
        /// <summary>Get the earliest local log start offset (v8+, KIP-405 tiered storage)</summary>
        public const long EarliestLocalTimestamp = -4;
        /// <summary>Get the last tiered offset (v9+, KIP-1005)</summary>
        public const long LastTieredOffset = -5;
        /// <summary>Get the earliest pending upload offset (v11+, KIP-1023)</summary>
        public const long EarliestPendingUploadOffset = -6;
    }

    /// <summary>The broker ID of the requester, or -1 if this request is being made by a normal consumer.</summary>
    public required int ReplicaId { get; init; } // -1 for consumer

    /// <summary>
    /// This setting controls the visibility of transactional records. Using READ_UNCOMMITTED (isolation_level = 0)
    /// makes all records visible. With READ_COMMITTED (isolation_level = 1), non-transactional and COMMITTED
    /// transactional records are visible. To be more concrete, READ_COMMITTED returns all data from offsets smaller
    /// than the current LSO (last stable offset), and enables the inclusion of the list of aborted transactions in
    /// the result, which allows consumers to discard ABORTED transactional records.
    /// </summary>
    public required byte IsolationLevel { get; init; } // 0 = READ_UNCOMMITTED, 1 = READ_COMMITTED (v2+)

    /// <summary>Each topic in the request.</summary>
    public required List<TopicPartitionTimestamp> Topics { get; init; }
    /// <summary>Timeout in milliseconds for async remote storage (v10+, KIP-1075)</summary>
    public int TimeoutMs { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        WriteHeader(writer);

        writer.WriteInt32(ReplicaId);

        if (ApiVersion >= 2)
        {
            writer.WriteInt8((sbyte)IsolationLevel);
        }

        // Write topics array
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.ListOffsets, ApiVersion);
        if (isFlexible)
        {
            writer.WriteCompactArray(Topics.ToArray(), (topic) =>
            {
                writer.WriteCompactString(topic.Topic);
                writer.WriteCompactArray(topic.Partitions.ToArray(), (partition) =>
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    // CurrentLeaderEpoch (v4+)
                    if (ApiVersion >= 4)
                    {
                        writer.WriteInt32(partition.CurrentLeaderEpoch);
                    }
                    writer.WriteInt64(partition.Timestamp);
                    writer.WriteVarInt(0); // Tagged fields
                });
                writer.WriteVarInt(0); // Tagged fields
            });
            // TimeoutMs (v10+)
            if (ApiVersion >= 10)
            {
                writer.WriteInt32(TimeoutMs);
            }
            writer.WriteVarInt(0); // Tagged fields
        }
        else
        {
            writer.WriteInt32(Topics.Count);
            foreach (var topic in Topics)
            {
                writer.WriteString(topic.Topic);
                writer.WriteInt32(topic.Partitions.Count);
                foreach (var partition in topic.Partitions)
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    // CurrentLeaderEpoch (v4+)
                    if (ApiVersion >= 4)
                    {
                        writer.WriteInt32(partition.CurrentLeaderEpoch);
                    }
                    writer.WriteInt64(partition.Timestamp);
                }
            }
        }
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static ListOffsetsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        int replicaId = BinaryHelpers.ReadInt32BigEndian(reader);
        byte isolationLevel = 0;

        if (apiVersion >= 2)
        {
            isolationLevel = reader.ReadByte();
        }

        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.ListOffsets, apiVersion);
        var topics = new List<TopicPartitionTimestamp>();
        int timeoutMs = 0;

        int topicCount;
        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remaining = new byte[stream.Length - stream.Position];
            stream.Read(remaining, 0, remaining.Length);
            var kafkaReader = new KafkaProtocolReader(remaining);

            topicCount = kafkaReader.ReadVarInt() - 1;
            for (int i = 0; i < topicCount; i++)
            {
                var topicName = kafkaReader.ReadCompactString();
                var partitionCount = kafkaReader.ReadVarInt() - 1;
                var partitions = new List<PartitionTimestamp>();

                for (int j = 0; j < partitionCount; j++)
                {
                    var partitionIndex = kafkaReader.ReadInt32();
                    int currentLeaderEpoch = -1;

                    // CurrentLeaderEpoch (v4+)
                    if (apiVersion >= 4)
                    {
                        currentLeaderEpoch = kafkaReader.ReadInt32();
                    }

                    long timestamp = kafkaReader.ReadInt64();

                    partitions.Add(new PartitionTimestamp
                    {
                        PartitionIndex = partitionIndex,
                        CurrentLeaderEpoch = currentLeaderEpoch,
                        Timestamp = timestamp
                    });

                    kafkaReader.ReadVarInt(); // Skip tagged fields
                }

                topics.Add(new TopicPartitionTimestamp
                {
                    Topic = topicName ?? string.Empty,
                    Partitions = partitions
                });

                kafkaReader.ReadVarInt(); // Skip tagged fields
            }

            // TimeoutMs (v10+)
            if (apiVersion >= 10)
            {
                timeoutMs = kafkaReader.ReadInt32();
            }

            kafkaReader.ReadVarInt(); // Skip request tagged fields
            stream.Position = stream.Length - kafkaReader.Remaining;
        }
        else
        {
            topicCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < topicCount; i++)
            {
                var topicName = BinaryHelpers.ReadString(reader);
                var partitionCount = BinaryHelpers.ReadInt32BigEndian(reader);
                var partitions = new List<PartitionTimestamp>();

                for (int j = 0; j < partitionCount; j++)
                {
                    var partitionIndex = BinaryHelpers.ReadInt32BigEndian(reader);
                    int currentLeaderEpoch = -1;

                    // CurrentLeaderEpoch (v4+)
                    if (apiVersion >= 4)
                    {
                        currentLeaderEpoch = BinaryHelpers.ReadInt32BigEndian(reader);
                    }

                    long timestamp = BinaryHelpers.ReadInt64BigEndian(reader);

                    partitions.Add(new PartitionTimestamp
                    {
                        PartitionIndex = partitionIndex,
                        CurrentLeaderEpoch = currentLeaderEpoch,
                        Timestamp = timestamp
                    });
                }

                topics.Add(new TopicPartitionTimestamp
                {
                    Topic = topicName,
                    Partitions = partitions
                });
            }
        }

        return new ListOffsetsRequest
        {
            ApiKey = ApiKey.ListOffsets,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            ReplicaId = replicaId,
            IsolationLevel = isolationLevel,
            Topics = topics,
            TimeoutMs = timeoutMs
        };
    }

}

/// <summary>The timestamps to look up in one topic.</summary>
public sealed class TopicPartitionTimestamp
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required List<PartitionTimestamp> Partitions { get; init; }
}

/// <summary>The timestamp to look up in one partition.</summary>
public sealed class PartitionTimestamp
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }
    /// <summary>The current leader epoch (v4+), -1 if not specified</summary>
    public int CurrentLeaderEpoch { get; init; } = -1;
    /// <summary>
    /// The timestamp to query. Use ListOffsetsRequest.TimestampType constants:
    /// -1 = latest, -2 = earliest, -3 = max timestamp (v7+), -4 = local log start (v8+),
    /// -5 = last tiered offset (v9+), -6 = earliest pending upload offset (v11+)
    /// </summary>
    public required long Timestamp { get; init; }
}

/// <summary>
/// ListOffsets response
/// </summary>
public sealed class ListOffsetsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>Each topic in the response.</summary>
    public required List<TopicPartitionOffsets> Topics { get; init; }

    /// <summary>
    /// Read a ListOffsets response the way a client receives it (#236). <paramref name="body"/>
    /// is everything after the correlation id. Versions 1-5 only: non-flexible, with one offset
    /// per partition (v0 answers with an array). The Kafka wire client sends v2.
    /// </summary>
    public static ListOffsetsResponse ReadFrom(ReadOnlySpan<byte> body, short apiVersion, int correlationId)
    {
        if (apiVersion < 1 || apiVersion >= 6)
        {
            throw new NotSupportedException($"Reading a ListOffsets response v{apiVersion} is not implemented.");
        }

        var reader = new KafkaProtocolReader(body.ToArray());
        var throttleTimeMs = apiVersion >= 2 ? reader.ReadInt32() : 0;
        var topicCount = reader.ReadInt32();
        var topics = new List<TopicPartitionOffsets>(Math.Max(0, topicCount));
        for (var t = 0; t < topicCount; t++)
        {
            var topic = reader.ReadString() ?? string.Empty;
            var partitionCount = reader.ReadInt32();
            var partitions = new List<PartitionOffsetInfo>(Math.Max(0, partitionCount));
            for (var p = 0; p < partitionCount; p++)
            {
                var index = reader.ReadInt32();
                var errorCode = (ErrorCode)reader.ReadInt16();
                var timestamp = reader.ReadInt64();
                var offset = reader.ReadInt64();
                var leaderEpoch = apiVersion >= 4 ? reader.ReadInt32() : -1;
                partitions.Add(new PartitionOffsetInfo
                {
                    PartitionIndex = index,
                    ErrorCode = errorCode,
                    Timestamp = timestamp,
                    Offset = offset,
                    LeaderEpoch = leaderEpoch,
                });
            }
            topics.Add(new TopicPartitionOffsets { Topic = topic, Partitions = partitions });
        }

        return new ListOffsetsResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            ThrottleTimeMs = throttleTimeMs,
            Topics = topics,
        };
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 6;

        // Response header
        writer.WriteInt32(CorrelationId);

        // Response header tagged fields (v6+)
        if (isFlexible)
        {
            writer.WriteVarInt(0); // No header tagged fields
        }

        if (ApiVersion >= 2)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }
        if (isFlexible)
        {
            writer.WriteCompactArray(Topics.ToArray(), (topic) =>
            {
                writer.WriteCompactString(topic.Topic);
                writer.WriteCompactArray(topic.Partitions.ToArray(), (partition) =>
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    writer.WriteInt16((short)partition.ErrorCode);

                    if (ApiVersion >= 1)
                    {
                        writer.WriteInt64(partition.Timestamp);
                        writer.WriteInt64(partition.Offset);
                    }
                    else
                    {
                        // V0 returns an array of offsets
                        writer.WriteInt32(1); // Array length
                        writer.WriteInt64(partition.Offset);
                    }

                    if (ApiVersion >= 4)
                    {
                        writer.WriteInt32(partition.LeaderEpoch);
                    }

                    writer.WriteVarInt(0); // Tagged fields
                });
                writer.WriteVarInt(0); // Tagged fields
            });
            writer.WriteVarInt(0); // Tagged fields
        }
        else
        {
            writer.WriteInt32(Topics.Count);
            foreach (var topic in Topics)
            {
                writer.WriteString(topic.Topic);
                writer.WriteInt32(topic.Partitions.Count);
                foreach (var partition in topic.Partitions)
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    writer.WriteInt16((short)partition.ErrorCode);

                    if (ApiVersion >= 1)
                    {
                        writer.WriteInt64(partition.Timestamp);
                        writer.WriteInt64(partition.Offset);
                    }
                    else
                    {
                        // V0 returns an array of offsets
                        writer.WriteInt32(1); // Array length
                        writer.WriteInt64(partition.Offset);
                    }

                    if (ApiVersion >= 4)
                    {
                        writer.WriteInt32(partition.LeaderEpoch);
                    }
                }
            }
        }
    }
}

/// <summary>The offsets found in one topic.</summary>
public sealed class TopicPartitionOffsets
{
    /// <summary>The name of the topic.</summary>
    public required string Topic { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required List<PartitionOffsetInfo> Partitions { get; init; }
}

/// <summary>The offset found in one partition.</summary>
public sealed class PartitionOffsetInfo
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <summary>The timestamp, in milliseconds since the epoch.</summary>
    public required long Timestamp { get; init; }

    /// <summary>The offset.</summary>
    public required long Offset { get; init; }

    /// <summary>The epoch of the leader, or -1.</summary>
    public int LeaderEpoch { get; init; } = -1;
}
