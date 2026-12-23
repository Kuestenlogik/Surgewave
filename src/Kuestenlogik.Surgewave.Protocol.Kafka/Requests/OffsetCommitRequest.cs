namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// OffsetCommit request - Commit offsets for a consumer group
/// v2-7: Non-flexible format with topic names
/// v8-9: Flexible format with topic names (v9 adds KIP-848 consumer protocol support)
/// v10+: Flexible format with TopicId (UUID) instead of topic names
/// </summary>
public sealed class OffsetCommitRequest : KafkaRequest
{
    /// <summary>The unique group identifier.</summary>
    public required string GroupId { get; init; }
    /// <summary>GenerationId (classic protocol) or MemberEpoch (KIP-848 consumer protocol)</summary>
    public int GenerationIdOrMemberEpoch { get; init; } = -1;

    /// <summary>The member ID assigned by the group coordinator.</summary>
    public string? MemberId { get; init; }

    /// <summary>The unique identifier of the consumer instance provided by end user.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>The time period in ms to retain the offset.</summary>
    public long RetentionTimeMs { get; init; } = -1; // v2-v4

    /// <summary>The topics to commit offsets for.</summary>
    public required List<TopicPartitionCommit> Topics { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        WriteHeader(writer);

        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.OffsetCommit, ApiVersion);

        if (isFlexible)
        {
            writer.WriteCompactString(GroupId);
        }
        else
        {
            writer.WriteString(GroupId);
        }

        if (ApiVersion >= 1)
        {
            writer.WriteInt32(GenerationIdOrMemberEpoch);
            if (isFlexible)
            {
                writer.WriteCompactString(MemberId ?? string.Empty);
            }
            else
            {
                writer.WriteString(MemberId ?? string.Empty);
            }
        }

        if (ApiVersion >= 7)
        {
            if (isFlexible)
            {
                writer.WriteCompactString(GroupInstanceId);
            }
            else
            {
                writer.WriteString(GroupInstanceId ?? string.Empty);
            }
        }

        if (ApiVersion >= 2 && ApiVersion <= 4)
        {
            writer.WriteInt64(RetentionTimeMs);
        }

        // Topics - v10+ uses TopicId instead of topic name
        if (isFlexible)
        {
            writer.WriteCompactArray(Topics.ToArray(), (topic) =>
            {
                if (ApiVersion >= 10)
                {
                    writer.WriteUuid(topic.TopicId);
                }
                else
                {
                    writer.WriteCompactString(topic.Topic);
                }
                writer.WriteCompactArray(topic.Partitions.ToArray(), (partition) =>
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    writer.WriteInt64(partition.CommittedOffset);

                    if (ApiVersion >= 6)
                    {
                        writer.WriteInt32(partition.CommittedLeaderEpoch);
                    }

                    if (ApiVersion == 1)
                    {
                        writer.WriteInt64(partition.CommitTimestamp);
                    }

                    writer.WriteCompactString(partition.Metadata ?? string.Empty);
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
                    writer.WriteInt64(partition.CommittedOffset);

                    if (ApiVersion >= 6)
                    {
                        writer.WriteInt32(partition.CommittedLeaderEpoch);
                    }

                    if (ApiVersion == 1)
                    {
                        writer.WriteInt64(partition.CommitTimestamp);
                    }

                    writer.WriteString(partition.Metadata ?? string.Empty);
                }
            }
        }
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static OffsetCommitRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.OffsetCommit, apiVersion);
        string groupId;
        int generationIdOrMemberEpoch = -1;
        string? memberId = null;
        string? groupInstanceId = null;
        long retentionTimeMs = -1;
        List<TopicPartitionCommit> topics;

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remaining = new byte[stream.Length - stream.Position];
            stream.Read(remaining, 0, remaining.Length);
            var kafkaReader = new KafkaProtocolReader(remaining);

            groupId = kafkaReader.ReadCompactString() ?? string.Empty;

            if (apiVersion >= 1)
            {
                generationIdOrMemberEpoch = kafkaReader.ReadInt32();
                memberId = kafkaReader.ReadCompactString();
            }

            if (apiVersion >= 7)
            {
                groupInstanceId = kafkaReader.ReadCompactString();
                if (groupInstanceId == string.Empty) groupInstanceId = null;
            }

            if (apiVersion >= 2 && apiVersion <= 4)
            {
                retentionTimeMs = kafkaReader.ReadInt64();
            }

            var topicCount = kafkaReader.ReadVarInt() - 1;
            topics = new List<TopicPartitionCommit>();

            for (int i = 0; i < topicCount; i++)
            {
                // v10+ uses TopicId instead of topic name
                string? topicName = null;
                Guid topicId = Guid.Empty;

                if (apiVersion >= 10)
                {
                    topicId = kafkaReader.ReadUuid();
                }
                else
                {
                    topicName = kafkaReader.ReadCompactString();
                }

                var partitionCount = kafkaReader.ReadVarInt() - 1;
                var partitions = new List<PartitionCommit>();

                for (int j = 0; j < partitionCount; j++)
                {
                    var partitionIndex = kafkaReader.ReadInt32();
                    var committedOffset = kafkaReader.ReadInt64();
                    int committedLeaderEpoch = -1;
                    long commitTimestamp = -1;

                    if (apiVersion >= 6)
                    {
                        committedLeaderEpoch = kafkaReader.ReadInt32();
                    }

                    if (apiVersion == 1)
                    {
                        commitTimestamp = kafkaReader.ReadInt64();
                    }

                    var metadata = kafkaReader.ReadCompactString();

                    partitions.Add(new PartitionCommit
                    {
                        PartitionIndex = partitionIndex,
                        CommittedOffset = committedOffset,
                        CommittedLeaderEpoch = committedLeaderEpoch,
                        CommitTimestamp = commitTimestamp,
                        Metadata = metadata
                    });

                    kafkaReader.ReadVarInt(); // Skip partition tagged fields
                }

                topics.Add(new TopicPartitionCommit
                {
                    Topic = topicName ?? string.Empty,
                    TopicId = topicId,
                    Partitions = partitions
                });

                kafkaReader.ReadVarInt(); // Skip topic tagged fields
            }

            kafkaReader.ReadVarInt(); // Skip request tagged fields
            stream.Position = stream.Length - kafkaReader.Remaining;
        }
        else
        {
            groupId = BinaryHelpers.ReadString(reader) ?? string.Empty;

            if (apiVersion >= 1)
            {
                generationIdOrMemberEpoch = BinaryHelpers.ReadInt32BigEndian(reader);
                memberId = BinaryHelpers.ReadString(reader);
            }

            if (apiVersion >= 7)
            {
                groupInstanceId = BinaryHelpers.ReadString(reader);
                if (groupInstanceId == string.Empty) groupInstanceId = null;
            }

            if (apiVersion >= 2 && apiVersion <= 4)
            {
                retentionTimeMs = BinaryHelpers.ReadInt64BigEndian(reader);
            }

            var topicCount = BinaryHelpers.ReadInt32BigEndian(reader);
            topics = new List<TopicPartitionCommit>();

            for (int i = 0; i < topicCount; i++)
            {
                var topicName = BinaryHelpers.ReadString(reader);
                var partitionCount = BinaryHelpers.ReadInt32BigEndian(reader);
                var partitions = new List<PartitionCommit>();

                for (int j = 0; j < partitionCount; j++)
                {
                    var partitionIndex = BinaryHelpers.ReadInt32BigEndian(reader);
                    var committedOffset = BinaryHelpers.ReadInt64BigEndian(reader);
                    int committedLeaderEpoch = -1;
                    long commitTimestamp = -1;

                    if (apiVersion >= 6)
                    {
                        committedLeaderEpoch = BinaryHelpers.ReadInt32BigEndian(reader);
                    }

                    if (apiVersion == 1)
                    {
                        commitTimestamp = BinaryHelpers.ReadInt64BigEndian(reader);
                    }

                    var metadata = BinaryHelpers.ReadString(reader);

                    partitions.Add(new PartitionCommit
                    {
                        PartitionIndex = partitionIndex,
                        CommittedOffset = committedOffset,
                        CommittedLeaderEpoch = committedLeaderEpoch,
                        CommitTimestamp = commitTimestamp,
                        Metadata = metadata
                    });
                }

                topics.Add(new TopicPartitionCommit
                {
                    Topic = topicName ?? string.Empty,
                    Partitions = partitions
                });
            }
        }

        return new OffsetCommitRequest
        {
            ApiKey = ApiKey.OffsetCommit,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            GroupId = groupId,
            GenerationIdOrMemberEpoch = generationIdOrMemberEpoch,
            MemberId = memberId,
            GroupInstanceId = groupInstanceId,
            RetentionTimeMs = retentionTimeMs,
            Topics = topics
        };
    }

}

/// <summary>The offsets to commit for one topic.</summary>
public sealed class TopicPartitionCommit
{
    /// <summary>Topic name (v0-9)</summary>
    public required string Topic { get; init; }
    /// <summary>Topic ID (v10+)</summary>
    public Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required List<PartitionCommit> Partitions { get; init; }
}

/// <summary>The offset to commit for one partition.</summary>
public sealed class PartitionCommit
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The committed offset.</summary>
    public required long CommittedOffset { get; init; }

    /// <summary>The leader epoch of the committed offset, or -1.</summary>
    public int CommittedLeaderEpoch { get; init; } = -1;

    /// <summary>When the offset was committed, in milliseconds since the epoch.</summary>
    public long CommitTimestamp { get; init; } = -1; // v1 only

    /// <summary>The text the consumer has stored with the offset, or <c>null</c>.</summary>
    public string? Metadata { get; init; }
}

/// <summary>
/// OffsetCommit response
/// v2-7: Non-flexible format with topic names
/// v8-9: Flexible format with topic names
/// v10+: Flexible format with TopicId (UUID) instead of topic names
/// </summary>
public sealed class OffsetCommitResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The responses for each topic.</summary>
    public required List<TopicPartitionCommitResult> Topics { get; init; }

    /// <summary>
    /// Read an OffsetCommit response the way a client receives it (#236). <paramref name="body"/>
    /// is everything after the correlation id. Non-flexible versions only (v0-7): the Kafka wire
    /// client sends v2.
    /// </summary>
    public static OffsetCommitResponse ReadFrom(ReadOnlySpan<byte> body, short apiVersion, int correlationId)
    {
        if (apiVersion >= 8)
        {
            throw new NotSupportedException($"Reading a flexible OffsetCommit response (v{apiVersion}) is not implemented.");
        }

        var reader = new KafkaProtocolReader(body.ToArray());
        var throttleTimeMs = apiVersion >= 3 ? reader.ReadInt32() : 0;
        var topicCount = reader.ReadInt32();
        var topics = new List<TopicPartitionCommitResult>(Math.Max(0, topicCount));
        for (var t = 0; t < topicCount; t++)
        {
            var topic = reader.ReadString() ?? string.Empty;
            var partitionCount = reader.ReadInt32();
            var partitions = new List<PartitionCommitResult>(Math.Max(0, partitionCount));
            for (var p = 0; p < partitionCount; p++)
            {
                partitions.Add(new PartitionCommitResult
                {
                    PartitionIndex = reader.ReadInt32(),
                    ErrorCode = (ErrorCode)reader.ReadInt16(),
                });
            }
            topics.Add(new TopicPartitionCommitResult { Topic = topic, Partitions = partitions });
        }

        return new OffsetCommitResponse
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
        // Response header
        writer.WriteInt32(CorrelationId);
        bool isFlexible = ApiVersion >= 8;
        if (isFlexible)
        {
            writer.WriteVarInt(0); // Response header tagged fields
        }

        if (ApiVersion >= 3)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }

        if (isFlexible)
        {
            writer.WriteCompactArray(Topics.ToArray(), (topic) =>
            {
                if (ApiVersion >= 10)
                {
                    writer.WriteUuid(topic.TopicId);
                }
                else
                {
                    writer.WriteCompactString(topic.Topic);
                }
                writer.WriteCompactArray(topic.Partitions.ToArray(), (partition) =>
                {
                    writer.WriteInt32(partition.PartitionIndex);
                    writer.WriteInt16((short)partition.ErrorCode);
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
                }
            }
        }
    }
}

/// <summary>The outcome of the commit for one topic.</summary>
public sealed class TopicPartitionCommitResult
{
    /// <summary>Topic name (v0-9)</summary>
    public required string Topic { get; init; }
    /// <summary>Topic ID (v10+)</summary>
    public Guid TopicId { get; init; }

    /// <summary>The partitions of the topic.</summary>
    public required List<PartitionCommitResult> Partitions { get; init; }
}

/// <summary>The outcome of the commit for one partition.</summary>
public sealed class PartitionCommitResult
{
    /// <summary>The number of the partition.</summary>
    public required int PartitionIndex { get; init; }

    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }
}
