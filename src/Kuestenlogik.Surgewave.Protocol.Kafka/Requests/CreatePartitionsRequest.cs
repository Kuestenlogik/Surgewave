namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka CreatePartitions request (API Key 37)
/// Used to increase the number of partitions for a topic.
/// Note: Partition count can only be increased, not decreased.
/// </summary>
public sealed class CreatePartitionsRequest : KafkaRequest
{
    /// <summary>Each topic that we want to create new partitions inside.</summary>
    public required List<TopicPartitionCount> Topics { get; init; }

    /// <summary>The time in ms to wait for the partitions to be created.</summary>
    public required int TimeoutMs { get; init; }

    /// <summary>If true, then validate the request, but don't actually increase the number of partitions.</summary>
    public bool ValidateOnly { get; init; }

    /// <summary>A topic with its new number of partitions, as the request carries it.</summary>
    public sealed class TopicPartitionCount
    {
        /// <summary>The topic name.</summary>
        public required string Name { get; init; }

        /// <summary>The new partition count.</summary>
        public required int Count { get; init; }

        /// <summary>The new partition assignments.</summary>
        public List<List<int>>? Assignments { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(Topics, flexible, topic =>
        {
            writer.WriteString(topic.Name, flexible);
            writer.WriteInt32(topic.Count);
            writer.WriteArray(topic.Assignments ?? [], flexible, assignment =>
            {
                writer.WriteArray(assignment, flexible, writer.WriteInt32);
                writer.WriteNoTaggedFields(flexible);
            });
            writer.WriteNoTaggedFields(flexible);
        });

        writer.WriteInt32(TimeoutMs);
        writer.WriteBoolean(ValidateOnly);
        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static CreatePartitionsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 2;
        var topics = new List<TopicPartitionCount>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var topicCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < topicCount; i++)
            {
                var name = protocolReader.ReadCompactString()!;
                var count = protocolReader.ReadInt32();

                // Assignments (COMPACT_ARRAY of COMPACT_ARRAY of INT32)
                var assignmentCount = protocolReader.ReadVarInt() - 1;
                List<List<int>>? assignments = null;
                if (assignmentCount > 0)
                {
                    assignments = new List<List<int>>();
                    for (int j = 0; j < assignmentCount; j++)
                    {
                        var brokerCount = protocolReader.ReadVarInt() - 1;
                        var brokerIds = new List<int>();
                        for (int k = 0; k < brokerCount; k++)
                        {
                            brokerIds.Add(protocolReader.ReadInt32());
                        }
                        protocolReader.ReadVarInt(); // tagged fields
                        assignments.Add(brokerIds);
                    }
                }

                protocolReader.ReadVarInt(); // topic tagged fields

                topics.Add(new TopicPartitionCount
                {
                    Name = name,
                    Count = count,
                    Assignments = assignments
                });
            }

            var timeoutMs = protocolReader.ReadInt32();
            var validateOnly = protocolReader.ReadInt8() != 0;
            protocolReader.ReadVarInt(); // request tagged fields

            return new CreatePartitionsRequest
            {
                ApiKey = ApiKey.CreatePartitions,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Topics = topics,
                TimeoutMs = timeoutMs,
                ValidateOnly = validateOnly
            };
        }
        else
        {
            // Non-flexible format (v0-v1)
            var topicCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < topicCount; i++)
            {
                var name = BinaryHelpers.ReadString(reader);
                var count = BinaryHelpers.ReadInt32BigEndian(reader);

                // Assignments
                var assignmentCount = BinaryHelpers.ReadInt32BigEndian(reader);
                List<List<int>>? assignments = null;
                if (assignmentCount > 0)
                {
                    assignments = new List<List<int>>();
                    for (int j = 0; j < assignmentCount; j++)
                    {
                        var brokerCount = BinaryHelpers.ReadInt32BigEndian(reader);
                        var brokerIds = new List<int>();
                        for (int k = 0; k < brokerCount; k++)
                        {
                            brokerIds.Add(BinaryHelpers.ReadInt32BigEndian(reader));
                        }
                        assignments.Add(brokerIds);
                    }
                }

                topics.Add(new TopicPartitionCount
                {
                    Name = name,
                    Count = count,
                    Assignments = assignments
                });
            }

            var timeoutMs = BinaryHelpers.ReadInt32BigEndian(reader);
            var validateOnly = reader.ReadByte() != 0;

            return new CreatePartitionsRequest
            {
                ApiKey = ApiKey.CreatePartitions,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Topics = topics,
                TimeoutMs = timeoutMs,
                ValidateOnly = validateOnly
            };
        }
    }
}

/// <summary>
/// Kafka CreatePartitions response
/// </summary>
public sealed class CreatePartitionsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The partition creation results for each topic.</summary>
    public required List<TopicResult> Results { get; init; }

    /// <summary>A topic and its outcome, as the response carries it.</summary>
    public sealed class TopicResult
    {
        /// <summary>The topic name.</summary>
        public required string Name { get; init; }

        /// <summary>The result error, or zero if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The result message, or null if there was no error.</summary>
        public string? ErrorMessage { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);

        if (isFlexible)
        {
            writer.WriteVarInt(Results.Count + 1); // COMPACT_ARRAY
            foreach (var result in Results)
            {
                writer.WriteCompactString(result.Name);
                writer.WriteInt16((short)result.ErrorCode);
                writer.WriteCompactString(result.ErrorMessage);
                writer.WriteVarInt(0); // topic tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Results.Count);
            foreach (var result in Results)
            {
                writer.WriteString(result.Name);
                writer.WriteInt16((short)result.ErrorCode);
                writer.WriteString(result.ErrorMessage);
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
