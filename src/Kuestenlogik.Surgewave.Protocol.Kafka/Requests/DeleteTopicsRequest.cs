namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka DeleteTopics request (API Key 20)
/// Used by admin clients to delete topics.
/// </summary>
public sealed class DeleteTopicsRequest : KafkaRequest
{
    /// <summary>The topics to delete, each by its name or, from version 6 on, by its id.</summary>
    public required List<TopicState> Topics { get; init; }

    public required int TimeoutMs { get; init; }

    /// <summary>A topic to delete: its name, or null and its id.</summary>
    public readonly record struct TopicState(string? Name, Guid TopicId = default);

    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        if (ApiVersion >= 6)
        {
            writer.WriteArray(Topics, flexible, topic =>
            {
                writer.WriteString(topic.Name, flexible);
                writer.WriteUuid(topic.TopicId);
                writer.WriteNoTaggedFields(flexible);
            });
        }
        else
        {
            writer.WriteArray(Topics, flexible, topic => writer.WriteString(topic.Name, flexible));
        }

        writer.WriteInt32(TimeoutMs);
        writer.WriteNoTaggedFields(flexible);
    }

    public static DeleteTopicsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 4;
        var topics = new List<TopicState>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            // v6+: Topics, each by a name or an id, in place of TopicNames
            if (apiVersion >= 6)
            {
                // Topics array (COMPACT_ARRAY)
                var topicCount = protocolReader.ReadVarInt() - 1;
                for (int i = 0; i < topicCount; i++)
                {
                    var name = protocolReader.ReadCompactString();
                    topics.Add(new TopicState(name, protocolReader.ReadUuid()));
                    protocolReader.ReadVarInt(); // tagged fields
                }
            }
            else
            {
                // TopicNames (COMPACT_ARRAY)
                var topicCount = protocolReader.ReadVarInt() - 1;
                for (int i = 0; i < topicCount; i++)
                {
                    var name = protocolReader.ReadCompactString();
                    if (name != null)
                    {
                        topics.Add(new TopicState(name));
                    }
                }
            }

            var timeoutMs = protocolReader.ReadInt32();
            protocolReader.ReadVarInt(); // tagged fields

            return new DeleteTopicsRequest
            {
                ApiKey = ApiKey.DeleteTopics,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Topics = topics,
                TimeoutMs = timeoutMs
            };
        }
        else
        {
            // Non-flexible format (v0-v3)
            var topicCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < topicCount; i++)
            {
                topics.Add(new TopicState(BinaryHelpers.ReadString(reader)));
            }
            var timeoutMs = BinaryHelpers.ReadInt32BigEndian(reader);

            return new DeleteTopicsRequest
            {
                ApiKey = ApiKey.DeleteTopics,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Topics = topics,
                TimeoutMs = timeoutMs
            };
        }
    }
}

/// <summary>
/// Kafka DeleteTopics response
/// </summary>
public sealed class DeleteTopicsResponse : KafkaResponse
{
    public int ThrottleTimeMs { get; init; } // v1+
    public required List<TopicResult> Responses { get; init; }

    public sealed class TopicResult
    {
        /// <summary>The topic's name; null only from version 6 on, for an id no topic has.</summary>
        public required string? Name { get; init; }

        public Guid TopicId { get; init; } // v6+
        public required ErrorCode ErrorCode { get; init; }
        public string? ErrorMessage { get; init; } // v5+
    }

    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 4;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response header tagged fields
        }

        // ThrottleTimeMs (v1+)
        if (ApiVersion >= 1)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }

        if (isFlexible)
        {
            writer.WriteVarInt(Responses.Count + 1); // COMPACT_ARRAY
            foreach (var result in Responses)
            {
                writer.WriteCompactString(result.Name);
                // TopicId (v6+, 16 bytes UUID)
                if (ApiVersion >= 6)
                {
                    writer.WriteUuid(result.TopicId);
                }
                writer.WriteInt16((short)result.ErrorCode);
                // ErrorMessage (v5+)
                if (ApiVersion >= 5)
                {
                    writer.WriteCompactString(result.ErrorMessage);
                }
                writer.WriteVarInt(0); // tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Responses.Count);
            foreach (var result in Responses)
            {
                writer.WriteString(result.Name);
                writer.WriteInt16((short)result.ErrorCode);
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
