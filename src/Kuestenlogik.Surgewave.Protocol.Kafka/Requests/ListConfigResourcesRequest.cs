namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka ListConfigResources request (API Key 74, v0-0).
/// KIP-714: Client telemetry - list metrics resources.
/// Lists available client metrics resources for telemetry subscriptions.
/// </summary>
public sealed class ListConfigResourcesRequest : KafkaRequest
{
    /// <summary>v1+: the config resource types to list; empty means all of them.</summary>
    public IReadOnlyList<sbyte> ResourceTypes { get; init; } = [];

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        if (ApiVersion >= 1)
        {
            writer.WriteArray(ResourceTypes, flexible, writer.WriteInt8);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static ListConfigResourcesRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        // ResourceTypes (v1+) was not read; the tagged-field count was read from its length.
        var resourceTypes = new List<sbyte>();
        if (apiVersion >= 1)
        {
            var count = reader.ReadVarInt() - 1;
            for (var i = 0; i < count; i++)
                resourceTypes.Add(reader.ReadInt8());
        }
        reader.SkipTaggedFields();
        return new ListConfigResourcesRequest
        {
            ApiKey = ApiKey.ListConfigResources,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            ResourceTypes = resourceTypes,
        };
    }
}

/// <summary>
/// Kafka ListConfigResources response (API Key 74, v0-0).
/// </summary>
public sealed class ListConfigResourcesResponse : KafkaResponse
{
    /// <summary>Duration in milliseconds for which the request was throttled.</summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The error code, or 0 if there was no error.</summary>
    public ErrorCode ErrorCode { get; init; }

    /// <summary>Each client metrics resource in the response.</summary>
    public required List<ConfigResource> ConfigResources { get; init; }

    /// <summary>A resource with a configuration, as the response carries it.</summary>
    public sealed class ConfigResource
    {
        /// <summary>The resource name.</summary>
        public required string Name { get; init; }

        /// <summary>v1+: the config resource type, as Kafka's ConfigResource.Type (16 = client metrics).</summary>
        public sbyte ResourceType { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        writer.WriteInt32(CorrelationId);
        writer.WriteVarInt(0); // Response header tagged fields

        writer.WriteInt32(ThrottleTimeMs);
        writer.WriteInt16((short)ErrorCode);

        writer.WriteVarInt(ConfigResources.Count + 1);
        foreach (var resource in ConfigResources)
        {
            writer.WriteCompactString(resource.Name);
            if (ApiVersion >= 1)
            {
                // v1+: the resource's config type (KIP-1142); missing, a v1 response came up a byte short.
                writer.WriteInt8(resource.ResourceType);
            }
            writer.WriteVarInt(0); // Resource tagged fields
        }

        writer.WriteVarInt(0); // Body tagged fields
    }

    /// <summary>Reads the body of the response in the given version.</summary>
    public static ListConfigResourcesResponse ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId)
    {
        reader.SkipTaggedFields(); // Response header tagged fields

        var throttleTimeMs = reader.ReadInt32();
        var errorCode = (ErrorCode)reader.ReadInt16();

        var resourceCount = reader.ReadVarInt() - 1;
        var clientMetricsResources = new List<ConfigResource>(resourceCount);
        for (int i = 0; i < resourceCount; i++)
        {
            var name = reader.ReadCompactString() ?? "";
            reader.SkipTaggedFields();

            clientMetricsResources.Add(new ConfigResource
            {
                Name = name
            });
        }

        reader.SkipTaggedFields();

        return new ListConfigResourcesResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            ThrottleTimeMs = throttleTimeMs,
            ErrorCode = errorCode,
            ConfigResources = clientMetricsResources
        };
    }
}
