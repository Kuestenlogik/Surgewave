namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka CreateTopics request (API Key 19)
/// Used by admin clients and Kafka Connect to create topics.
/// </summary>
public sealed class CreateTopicsRequest : KafkaRequest
{
    /// <summary>The topics to create.</summary>
    public required List<TopicToCreate> Topics { get; init; }

    /// <summary>How long to wait in milliseconds before timing out the request.</summary>
    public required int TimeoutMs { get; init; }

    /// <summary>If true, check that the topics can be created as specified, but don't create anything.</summary>
    public bool ValidateOnly { get; init; } // v1+

    /// <summary>A topic to create, as the request carries it.</summary>
    public sealed class TopicToCreate
    {
        /// <summary>The name.</summary>
        public required string Name { get; init; }

        /// <summary>
        /// The number of partitions to create in the topic, or -1 if we are either specifying a manual partition
        /// assignment or using the default partitions.
        /// </summary>
        public required int NumPartitions { get; init; }

        /// <summary>
        /// The number of replicas to create for each partition in the topic, or -1 if we are either specifying a
        /// manual partition assignment or using the default replication factor.
        /// </summary>
        public required short ReplicationFactor { get; init; }

        /// <summary>The manual partition assignment, or the empty array if we are using automatic assignment.</summary>
        public List<ReplicaAssignment>? Assignments { get; init; }

        /// <summary>The custom topic configurations to set.</summary>
        public Dictionary<string, string>? Configs { get; init; }
    }

    /// <summary>A replica assignment, as the request carries it.</summary>
    public sealed class ReplicaAssignment
    {
        /// <summary>The number of the partition.</summary>
        public required int Partition { get; init; }

        /// <summary>The brokers to place the partition on.</summary>
        public required List<int> BrokerIds { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(Topics, flexible, topic =>
        {
            writer.WriteString(topic.Name, flexible);
            writer.WriteInt32(topic.NumPartitions);
            writer.WriteInt16(topic.ReplicationFactor);
            writer.WriteArray(topic.Assignments ?? [], flexible, assignment =>
            {
                writer.WriteInt32(assignment.Partition);
                writer.WriteArray(assignment.BrokerIds, flexible, writer.WriteInt32);
                writer.WriteNoTaggedFields(flexible);
            });
            writer.WriteArray(topic.Configs ?? [], flexible, config =>
            {
                writer.WriteString(config.Key, flexible);
                writer.WriteString(config.Value, flexible);
                writer.WriteNoTaggedFields(flexible);
            });
            writer.WriteNoTaggedFields(flexible);
        });

        writer.WriteInt32(TimeoutMs);

        if (ApiVersion >= 1)
        {
            writer.WriteBoolean(ValidateOnly);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static CreateTopicsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 5;
        var topics = new List<TopicToCreate>();

        int topicCount;
        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            topicCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < topicCount; i++)
            {
                var name = protocolReader.ReadCompactString()!;
                var numPartitions = protocolReader.ReadInt32();
                var replicationFactor = protocolReader.ReadInt16();

                // Assignments (COMPACT_ARRAY)
                var assignmentCount = protocolReader.ReadVarInt() - 1;
                List<ReplicaAssignment>? assignments = null;
                if (assignmentCount > 0)
                {
                    assignments = new List<ReplicaAssignment>();
                    for (int j = 0; j < assignmentCount; j++)
                    {
                        var partition = protocolReader.ReadInt32();
                        var brokerCount = protocolReader.ReadVarInt() - 1;
                        var brokerIds = new List<int>();
                        for (int k = 0; k < brokerCount; k++)
                        {
                            brokerIds.Add(protocolReader.ReadInt32());
                        }
                        protocolReader.ReadVarInt(); // tagged fields
                        assignments.Add(new ReplicaAssignment { Partition = partition, BrokerIds = brokerIds });
                    }
                }

                // Configs (COMPACT_ARRAY)
                var configCount = protocolReader.ReadVarInt() - 1;
                Dictionary<string, string>? configs = null;
                if (configCount > 0)
                {
                    configs = new Dictionary<string, string>();
                    for (int j = 0; j < configCount; j++)
                    {
                        var configName = protocolReader.ReadCompactString()!;
                        var configValue = protocolReader.ReadCompactString();
                        configs[configName] = configValue ?? "";
                        protocolReader.ReadVarInt(); // tagged fields
                    }
                }

                protocolReader.ReadVarInt(); // topic tagged fields

                topics.Add(new TopicToCreate
                {
                    Name = name,
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor,
                    Assignments = assignments,
                    Configs = configs
                });
            }

            var timeoutMs = protocolReader.ReadInt32();
            var validateOnly = apiVersion >= 1 && protocolReader.ReadInt8() != 0;
            protocolReader.ReadVarInt(); // request tagged fields

            return new CreateTopicsRequest
            {
                ApiKey = ApiKey.CreateTopics,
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
            // Non-flexible format (v0-v4)
            topicCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < topicCount; i++)
            {
                var name = BinaryHelpers.ReadString(reader);
                var numPartitions = BinaryHelpers.ReadInt32BigEndian(reader);
                var replicationFactor = BinaryHelpers.ReadInt16BigEndian(reader);

                // Assignments
                var assignmentCount = BinaryHelpers.ReadInt32BigEndian(reader);
                List<ReplicaAssignment>? assignments = null;
                if (assignmentCount > 0)
                {
                    assignments = new List<ReplicaAssignment>();
                    for (int j = 0; j < assignmentCount; j++)
                    {
                        var partition = BinaryHelpers.ReadInt32BigEndian(reader);
                        var brokerCount = BinaryHelpers.ReadInt32BigEndian(reader);
                        var brokerIds = new List<int>();
                        for (int k = 0; k < brokerCount; k++)
                        {
                            brokerIds.Add(BinaryHelpers.ReadInt32BigEndian(reader));
                        }
                        assignments.Add(new ReplicaAssignment { Partition = partition, BrokerIds = brokerIds });
                    }
                }

                // Configs
                var configCount = BinaryHelpers.ReadInt32BigEndian(reader);
                Dictionary<string, string>? configs = null;
                if (configCount > 0)
                {
                    configs = new Dictionary<string, string>();
                    for (int j = 0; j < configCount; j++)
                    {
                        var configName = BinaryHelpers.ReadString(reader);
                        var configValue = BinaryHelpers.ReadString(reader);
                        configs[configName] = configValue ?? "";
                    }
                }

                topics.Add(new TopicToCreate
                {
                    Name = name,
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor,
                    Assignments = assignments,
                    Configs = configs
                });
            }

            var timeoutMs = BinaryHelpers.ReadInt32BigEndian(reader);
            var validateOnly = apiVersion >= 1 && reader.ReadByte() != 0;

            return new CreateTopicsRequest
            {
                ApiKey = ApiKey.CreateTopics,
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
/// Kafka CreateTopics response
/// </summary>
public sealed class CreateTopicsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; } // v2+

    /// <summary>Results for each topic we tried to create.</summary>
    public required List<TopicResult> Topics { get; init; }

    /// <summary>A topic and its outcome, as the response carries it.</summary>
    public sealed class TopicResult
    {
        /// <summary>The name.</summary>
        public required string Name { get; init; }

        /// <summary>The error code, or 0 if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The error message, or null if there was no error.</summary>
        public string? ErrorMessage { get; init; } // v1+

        /// <summary>v7+: the id of the created topic.</summary>
        public Guid TopicId { get; init; }

        /// <summary>Number of partitions of the topic.</summary>
        public int? NumPartitions { get; init; } // v5+

        /// <summary>Replication factor of the topic.</summary>
        public short? ReplicationFactor { get; init; } // v5+

        /// <summary>Configuration of the topic.</summary>
        public Dictionary<string, string>? Configs { get; init; } // v5+
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 5;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response header tagged fields
        }

        // ThrottleTimeMs (v2+)
        if (ApiVersion >= 2)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }

        if (isFlexible)
        {
            writer.WriteVarInt(Topics.Count + 1); // COMPACT_ARRAY
            foreach (var topic in Topics)
            {
                writer.WriteCompactString(topic.Name);
                // TopicId (v7+, 16 bytes UUID)
                if (ApiVersion >= 7)
                {
                    // The created topic's id, big-endian as every Kafka uuid; it was always zeros, written
                    // little-endian.
                    writer.WriteUuid(topic.TopicId);
                }
                writer.WriteInt16((short)topic.ErrorCode);
                writer.WriteCompactString(topic.ErrorMessage);

                // NumPartitions (v5+)
                writer.WriteInt32(topic.NumPartitions ?? -1);

                // ReplicationFactor (v5+)
                writer.WriteInt16(topic.ReplicationFactor ?? -1);

                // Configs (v5+, COMPACT_ARRAY)
                if (topic.Configs != null && topic.Configs.Count > 0)
                {
                    writer.WriteVarInt(topic.Configs.Count + 1);
                    foreach (var (name, value) in topic.Configs)
                    {
                        // CreatableTopicConfigs: Name, Value, ReadOnly, ConfigSource, IsSensitive — no synonyms.
                        // Written in another order with an extra synonyms array, a v5+ client read every
                        // topic after the first config from the wrong place.
                        writer.WriteCompactString(name);
                        writer.WriteCompactString(value);
                        writer.WriteBoolean(false); // ReadOnly
                        writer.WriteInt8(1);        // ConfigSource: DYNAMIC_TOPIC_CONFIG — set on this topic
                        writer.WriteBoolean(false); // IsSensitive
                        writer.WriteVarInt(0);      // tagged fields
                    }
                }
                else
                {
                    writer.WriteVarInt(1); // empty COMPACT_ARRAY
                }

                writer.WriteVarInt(0); // topic tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Topics.Count);
            foreach (var topic in Topics)
            {
                writer.WriteString(topic.Name);
                writer.WriteInt16((short)topic.ErrorCode);

                // ErrorMessage (v1+)
                if (ApiVersion >= 1)
                {
                    writer.WriteString(topic.ErrorMessage);
                }
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
