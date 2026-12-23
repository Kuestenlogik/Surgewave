namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Heartbeat request - Keep group membership alive
/// </summary>
public sealed class HeartbeatRequest : KafkaRequest
{
    /// <summary>The group id.</summary>
    public required string GroupId { get; init; }

    /// <summary>The generation of the group.</summary>
    public required int GenerationId { get; init; }

    /// <summary>The member ID.</summary>
    public required string MemberId { get; init; }

    /// <summary>The unique identifier of the consumer instance provided by end user.</summary>
    public string? GroupInstanceId { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteString(GroupId, flexible);
        writer.WriteInt32(GenerationId);
        writer.WriteString(MemberId, flexible);

        if (ApiVersion >= 3)
        {
            writer.WriteString(GroupInstanceId, flexible);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static HeartbeatRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        // v4+ is flexible: compact strings and tagged fields. Read as v0-3, a Java consumer's heartbeat
        // ran out of bytes ("Expected 4 bytes but read 0") and its group never stayed alive.
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.Heartbeat, apiVersion);
        var groupId = (isFlexible ? reader.ReadCompactString() : reader.ReadString()) ?? string.Empty;
        var generationId = reader.ReadInt32();
        var memberId = (isFlexible ? reader.ReadCompactString() : reader.ReadString()) ?? string.Empty;
        string? groupInstanceId = apiVersion >= 3
            ? (isFlexible ? reader.ReadCompactString() : reader.ReadString())
            : null;
        if (isFlexible)
            reader.SkipTaggedFields();

        return new HeartbeatRequest
        {
            ApiKey = ApiKey.Heartbeat,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            GroupId = groupId,
            GenerationId = generationId,
            MemberId = memberId,
            GroupInstanceId = groupInstanceId
        };
    }

}

/// <summary>
/// Heartbeat response
/// </summary>
public sealed class HeartbeatResponse : KafkaResponse
{
    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        // Response header
        writer.WriteInt32(CorrelationId);
        bool isFlexible = ApiVersion >= 4;
        if (isFlexible)
        {
            writer.WriteVarInt(0); // Response header tagged fields
        }

        // Response body
        // Version 0: error_code
        // Version 1+: throttle_time_ms, error_code
        // Version 4+: Flexible format with tagged fields

        if (ApiVersion >= 1)
        {
            writer.WriteInt32(0); // ThrottleTimeMs
        }

        writer.WriteInt16((short)ErrorCode);

        // Body tagged fields for flexible versions (v4+)
        if (isFlexible)
        {
            writer.WriteVarInt(0); // No body tagged fields
        }
    }
}
