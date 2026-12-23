namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka AlterConfigs request (API Key 33)
/// Alters configuration settings for resources like topics and brokers.
/// </summary>
public sealed class AlterConfigsRequest : KafkaRequest
{
    /// <summary>The updates for each resource.</summary>
    public required List<AlterConfigResource> Resources { get; init; }

    /// <summary><c>true</c> if we should validate the request, but not change the configurations.</summary>
    public bool ValidateOnly { get; init; }

    /// <summary>A resource, as the request carries it.</summary>
    public sealed class AlterConfigResource
    {
        /// <summary>The resource type.</summary>
        public required ConfigResourceType ResourceType { get; init; }

        /// <summary>The resource name.</summary>
        public required string ResourceName { get; init; }

        /// <summary>The configurations.</summary>
        public required List<AlterConfigEntry> Configs { get; init; }
    }

    /// <summary>A configuration value, as the request carries it.</summary>
    public sealed class AlterConfigEntry
    {
        /// <summary>The configuration key name.</summary>
        public required string Name { get; init; }

        /// <summary>The value to set for the configuration key.</summary>
        public string? Value { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        WriteHeader(writer);

        if (isFlexible)
        {
            // Resources COMPACT_ARRAY (count + 1)
            writer.WriteVarInt(Resources.Count + 1);
            foreach (var resource in Resources)
            {
                writer.WriteInt8((sbyte)resource.ResourceType);
                writer.WriteCompactString(resource.ResourceName);

                // Configs COMPACT_ARRAY
                writer.WriteVarInt(resource.Configs.Count + 1);
                foreach (var config in resource.Configs)
                {
                    writer.WriteCompactString(config.Name);
                    writer.WriteCompactString(config.Value);
                    writer.WriteVarInt(0); // Config-entry tagged fields
                }

                writer.WriteVarInt(0); // Resource tagged fields
            }

            writer.WriteInt8(ValidateOnly ? (sbyte)1 : (sbyte)0);
            writer.WriteVarInt(0); // Body tagged fields
        }
        else
        {
            writer.WriteInt32(Resources.Count);
            foreach (var resource in Resources)
            {
                writer.WriteInt8((sbyte)resource.ResourceType);
                writer.WriteString(resource.ResourceName);
                writer.WriteInt32(resource.Configs.Count);
                foreach (var config in resource.Configs)
                {
                    writer.WriteString(config.Name);
                    writer.WriteString(config.Value);
                }
            }
            writer.WriteInt8(ValidateOnly ? (sbyte)1 : (sbyte)0);
        }
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static AlterConfigsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 2;
        var resources = new List<AlterConfigResource>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var resourceCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < resourceCount; i++)
            {
                var resourceType = (ConfigResourceType)protocolReader.ReadInt8();
                var resourceName = protocolReader.ReadCompactString()!;

                var configCount = protocolReader.ReadVarInt() - 1;
                var configs = new List<AlterConfigEntry>();
                for (int j = 0; j < configCount; j++)
                {
                    var name = protocolReader.ReadCompactString()!;
                    var value = protocolReader.ReadCompactString();
                    protocolReader.ReadVarInt(); // tagged fields
                    configs.Add(new AlterConfigEntry { Name = name, Value = value });
                }

                protocolReader.ReadVarInt(); // resource tagged fields

                resources.Add(new AlterConfigResource
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    Configs = configs
                });
            }

            var validateOnly = protocolReader.ReadInt8() != 0;
            protocolReader.ReadVarInt(); // request tagged fields

            return new AlterConfigsRequest
            {
                ApiKey = ApiKey.AlterConfigs,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Resources = resources,
                ValidateOnly = validateOnly
            };
        }
        else
        {
            var resourceCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < resourceCount; i++)
            {
                var resourceType = (ConfigResourceType)reader.ReadSByte();
                var resourceName = BinaryHelpers.ReadString(reader);

                var configCount = BinaryHelpers.ReadInt32BigEndian(reader);
                var configs = new List<AlterConfigEntry>();
                for (int j = 0; j < configCount; j++)
                {
                    var name = BinaryHelpers.ReadString(reader);
                    var value = BinaryHelpers.ReadString(reader);
                    configs.Add(new AlterConfigEntry { Name = name, Value = value });
                }

                resources.Add(new AlterConfigResource
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    Configs = configs
                });
            }

            var validateOnly = reader.ReadByte() != 0;

            return new AlterConfigsRequest
            {
                ApiKey = ApiKey.AlterConfigs,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Resources = resources,
                ValidateOnly = validateOnly
            };
        }
    }
}

/// <summary>
/// Kafka AlterConfigs response
/// </summary>
public sealed class AlterConfigsResponse : KafkaResponse
{
    /// <summary>
    /// Duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request
    /// did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The outcome of each resource.</summary>
    public required List<AlterConfigsResult> Results { get; init; }

    /// <summary>A resource and its outcome, as the response carries it.</summary>
    public sealed class AlterConfigsResult
    {
        /// <summary>The resource error code.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The resource error message, or null if there was no error.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The resource type.</summary>
        public required ConfigResourceType ResourceType { get; init; }

        /// <summary>The resource name.</summary>
        public required string ResourceName { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);

        if (isFlexible)
        {
            writer.WriteVarInt(Results.Count + 1); // COMPACT_ARRAY
            foreach (var result in Results)
            {
                writer.WriteInt16((short)result.ErrorCode);
                writer.WriteCompactString(result.ErrorMessage);
                writer.WriteInt8((sbyte)result.ResourceType);
                writer.WriteCompactString(result.ResourceName);
                writer.WriteVarInt(0); // result tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Results.Count);
            foreach (var result in Results)
            {
                writer.WriteInt16((short)result.ErrorCode);
                writer.WriteString(result.ErrorMessage);
                writer.WriteInt8((sbyte)result.ResourceType);
                writer.WriteString(result.ResourceName);
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
