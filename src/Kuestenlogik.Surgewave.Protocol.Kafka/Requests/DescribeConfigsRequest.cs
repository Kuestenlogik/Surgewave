namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka DescribeConfigs request (API Key 32)
/// Returns configuration settings for resources like topics and brokers.
/// </summary>
public sealed class DescribeConfigsRequest : KafkaRequest
{
    /// <summary>The resources whose configurations we want to describe.</summary>
    public required List<ConfigResource> Resources { get; init; }

    /// <summary><c>true</c> if we should include all synonyms.</summary>
    public bool IncludeSynonyms { get; init; } // v1+

    /// <summary><c>true</c> if we should include configuration documentation.</summary>
    public bool IncludeDocumentation { get; init; } // v3+

    /// <summary>A resource with a configuration, as the request carries it.</summary>
    public sealed class ConfigResource
    {
        /// <summary>The resource type.</summary>
        public required ConfigResourceType ResourceType { get; init; }

        /// <summary>The resource name.</summary>
        public required string ResourceName { get; init; }

        /// <summary>The configuration keys to list, or null to list all configuration keys.</summary>
        public List<string>? ConfigurationKeys { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(Resources, flexible, resource =>
        {
            writer.WriteInt8((sbyte)resource.ResourceType);
            writer.WriteString(resource.ResourceName, flexible);
            writer.WriteArray(resource.ConfigurationKeys, flexible, key => writer.WriteString(key, flexible)); // null = all keys
            writer.WriteNoTaggedFields(flexible);
        });

        if (ApiVersion >= 1)
        {
            writer.WriteBoolean(IncludeSynonyms);
        }

        if (ApiVersion >= 3)
        {
            writer.WriteBoolean(IncludeDocumentation);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static DescribeConfigsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 4;
        var resources = new List<ConfigResource>();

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

                var keyCount = protocolReader.ReadVarInt() - 1;
                List<string>? configKeys = null;
                if (keyCount >= 0)
                {
                    configKeys = new List<string>();
                    for (int j = 0; j < keyCount; j++)
                    {
                        var key = protocolReader.ReadCompactString();
                        if (key != null)
                        {
                            configKeys.Add(key);
                        }
                    }
                }

                protocolReader.ReadVarInt(); // tagged fields

                resources.Add(new ConfigResource
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    ConfigurationKeys = configKeys
                });
            }

            var includeSynonyms = apiVersion >= 1 && protocolReader.ReadInt8() != 0;
            var includeDocumentation = apiVersion >= 3 && protocolReader.ReadInt8() != 0;
            protocolReader.ReadVarInt(); // tagged fields

            return new DescribeConfigsRequest
            {
                ApiKey = ApiKey.DescribeConfigs,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Resources = resources,
                IncludeSynonyms = includeSynonyms,
                IncludeDocumentation = includeDocumentation
            };
        }
        else
        {
            var resourceCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < resourceCount; i++)
            {
                var resourceType = (ConfigResourceType)reader.ReadSByte();
                var resourceName = BinaryHelpers.ReadString(reader);

                var keyCount = BinaryHelpers.ReadInt32BigEndian(reader);
                List<string>? configKeys = null;
                if (keyCount >= 0)
                {
                    configKeys = new List<string>();
                    for (int j = 0; j < keyCount; j++)
                    {
                        configKeys.Add(BinaryHelpers.ReadString(reader));
                    }
                }

                resources.Add(new ConfigResource
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    ConfigurationKeys = configKeys
                });
            }

            var includeSynonyms = apiVersion >= 1 && reader.BaseStream.Position < reader.BaseStream.Length && reader.ReadByte() != 0;
            var includeDocumentation = apiVersion >= 3 && reader.BaseStream.Position < reader.BaseStream.Length && reader.ReadByte() != 0;

            return new DescribeConfigsRequest
            {
                ApiKey = ApiKey.DescribeConfigs,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                Resources = resources,
                IncludeSynonyms = includeSynonyms,
                IncludeDocumentation = includeDocumentation
            };
        }
    }
}

/// <summary>The kind of resource a configuration belongs to.</summary>
public enum ConfigResourceType : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>A topic.</summary>
    Topic = 2,

    /// <summary>A broker, or with an empty name all of them.</summary>
    Broker = 4,

    /// <summary>The log levels of a broker.</summary>
    BrokerLogger = 8,

    /// <summary>A subscription to client metrics.</summary>
    ClientMetrics = 16,
    /// <summary>
    /// Group-level config resource (KIP-848 / KIP-932 / KIP-1240).
    /// Used by IncrementalAlterConfigs to mutate per-group settings like
    /// <c>share.delivery.count.limit</c>, <c>share.renew.acknowledge.enable</c>.
    /// </summary>
    Group = 32,
}

/// <summary>
/// Kafka DescribeConfigs response
/// </summary>
public sealed class DescribeConfigsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The results for each resource.</summary>
    public required List<DescribeConfigsResult> Results { get; init; }

    /// <summary>A resource with its configuration and its outcome, as the response carries it.</summary>
    public sealed class DescribeConfigsResult
    {
        /// <summary>The error code, or 0 if we were able to successfully describe the configurations.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The error message, or null if we were able to successfully describe the configurations.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The resource type.</summary>
        public required ConfigResourceType ResourceType { get; init; }

        /// <summary>The resource name.</summary>
        public required string ResourceName { get; init; }

        /// <summary>Each listed configuration.</summary>
        public required List<ConfigEntry> Configs { get; init; }
    }

    /// <summary>A configuration value, as the response carries it.</summary>
    public sealed class ConfigEntry
    {
        /// <summary>The name.</summary>
        public required string Name { get; init; }

        /// <summary>The value, or <c>null</c> if it is not set or secret.</summary>
        public string? Value { get; init; }

        /// <summary><c>true</c> if the configuration is read-only.</summary>
        public bool ReadOnly { get; init; }

        /// <summary>Whether the value is the default.</summary>
        public bool IsDefault { get; init; } // v0 only

        /// <summary>The configuration source.</summary>
        public ConfigSource ConfigSource { get; init; } // v1+

        /// <summary><c>true</c> if this configuration is sensitive.</summary>
        public bool IsSensitive { get; init; }

        /// <summary>The synonyms for this configuration key.</summary>
        public List<ConfigSynonym>? Synonyms { get; init; } // v1+

        /// <summary>
        /// The configuration data type. Type can be one of the following values - BOOLEAN, STRING, INT, SHORT, LONG,
        /// DOUBLE, LIST, CLASS, PASSWORD.
        /// </summary>
        public ConfigType ConfigType { get; init; } // v3+

        /// <summary>The configuration documentation.</summary>
        public string? Documentation { get; init; } // v3+
    }

    /// <summary>A place the value is also set at, as the response carries it.</summary>
    public sealed class ConfigSynonym
    {
        /// <summary>The name.</summary>
        public required string Name { get; init; }

        /// <summary>The value, or <c>null</c> if it is not set or secret.</summary>
        public string? Value { get; init; }

        /// <summary>The synonym source.</summary>
        public required ConfigSource Source { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 4;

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

                writer.WriteVarInt(result.Configs.Count + 1); // COMPACT_ARRAY
                foreach (var config in result.Configs)
                {
                    writer.WriteCompactString(config.Name);
                    writer.WriteCompactString(config.Value);
                    writer.WriteInt8(config.ReadOnly ? (sbyte)1 : (sbyte)0);

                    if (ApiVersion == 0)
                    {
                        writer.WriteInt8(config.IsDefault ? (sbyte)1 : (sbyte)0);
                    }
                    else
                    {
                        writer.WriteInt8((sbyte)config.ConfigSource);
                    }

                    writer.WriteInt8(config.IsSensitive ? (sbyte)1 : (sbyte)0);

                    // Synonyms (v1+)
                    if (ApiVersion >= 1)
                    {
                        if (config.Synonyms == null || config.Synonyms.Count == 0)
                        {
                            writer.WriteVarInt(1); // empty COMPACT_ARRAY
                        }
                        else
                        {
                            writer.WriteVarInt(config.Synonyms.Count + 1);
                            foreach (var synonym in config.Synonyms)
                            {
                                writer.WriteCompactString(synonym.Name);
                                writer.WriteCompactString(synonym.Value);
                                writer.WriteInt8((sbyte)synonym.Source);
                                writer.WriteVarInt(0); // tagged fields
                            }
                        }
                    }

                    // ConfigType and Documentation (v3+)
                    if (ApiVersion >= 3)
                    {
                        writer.WriteInt8((sbyte)config.ConfigType);
                        writer.WriteCompactString(config.Documentation);
                    }

                    writer.WriteVarInt(0); // config tagged fields
                }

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

                writer.WriteInt32(result.Configs.Count);
                foreach (var config in result.Configs)
                {
                    writer.WriteString(config.Name);
                    writer.WriteString(config.Value);
                    writer.WriteInt8(config.ReadOnly ? (sbyte)1 : (sbyte)0);

                    if (ApiVersion == 0)
                    {
                        writer.WriteInt8(config.IsDefault ? (sbyte)1 : (sbyte)0);
                    }
                    else
                    {
                        writer.WriteInt8((sbyte)config.ConfigSource);
                    }

                    writer.WriteInt8(config.IsSensitive ? (sbyte)1 : (sbyte)0);

                    // Synonyms (v1+)
                    if (ApiVersion >= 1)
                    {
                        if (config.Synonyms == null)
                        {
                            writer.WriteInt32(0);
                        }
                        else
                        {
                            writer.WriteInt32(config.Synonyms.Count);
                            foreach (var synonym in config.Synonyms)
                            {
                                writer.WriteString(synonym.Name);
                                writer.WriteString(synonym.Value);
                                writer.WriteInt8((sbyte)synonym.Source);
                            }
                        }
                    }

                    // ConfigType and Documentation (v3+)
                    if (ApiVersion >= 3)
                    {
                        writer.WriteInt8((sbyte)config.ConfigType);
                        writer.WriteString(config.Documentation);
                    }
                }
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}

/// <summary>Where the value of a configuration comes from.</summary>
public enum ConfigSource : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>Set for the topic.</summary>
    DynamicTopicConfig = 1,

    /// <summary>Set at runtime for the one broker.</summary>
    DynamicBrokerConfig = 2,

    /// <summary>Set at runtime for all brokers.</summary>
    DynamicDefaultBrokerConfig = 3,

    /// <summary>Set in the configuration file of the broker.</summary>
    StaticBrokerConfig = 4,

    /// <summary>Not set anywhere: the default.</summary>
    DefaultConfig = 5,

    /// <summary>Set at runtime for a logger of the broker.</summary>
    DynamicBrokerLoggerConfig = 6,

    /// <summary>Set for a subscription to client metrics.</summary>
    ClientMetricsConfig = 7,

    /// <summary>Set for the group.</summary>
    GroupConfig = 8
}

/// <summary>The type of a configuration value.</summary>
public enum ConfigType : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary><c>true</c> or <c>false</c>.</summary>
    Boolean = 1,

    /// <summary>Text.</summary>
    String = 2,

    /// <summary>A 32-bit integer.</summary>
    Int = 3,

    /// <summary>A 16-bit integer.</summary>
    Short = 4,

    /// <summary>A 64-bit integer.</summary>
    Long = 5,

    /// <summary>A floating point number.</summary>
    Double = 6,

    /// <summary>A list, separated by commas.</summary>
    List = 7,

    /// <summary>The name of a class.</summary>
    Class = 8,

    /// <summary>A secret, whose value is not given out.</summary>
    Password = 9
}
