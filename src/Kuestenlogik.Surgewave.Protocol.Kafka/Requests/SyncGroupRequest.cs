namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// SyncGroup request - Synchronize group state for a member
/// </summary>
public sealed class SyncGroupRequest : KafkaRequest
{
    /// <summary>The unique group identifier.</summary>
    public required string GroupId { get; init; }

    /// <summary>The generation of the group.</summary>
    public required int GenerationId { get; init; }

    /// <summary>The member ID assigned by the group.</summary>
    public required string MemberId { get; init; }

    /// <summary>The unique identifier of the consumer instance provided by end user.</summary>
    public string? GroupInstanceId { get; init; }

    /// <summary>v5+: the group's protocol type (e.g. "consumer"), as the member saw it in JoinGroup.</summary>
    public string? ProtocolType { get; init; }

    /// <summary>v5+: the group's chosen protocol (e.g. "range"), as the member saw it in JoinGroup.</summary>
    public string? ProtocolName { get; init; }

    /// <summary>Each assignment.</summary>
    public required GroupAssignment[] Assignments { get; init; }

    /// <summary>A member with its assignment, as the request carries it.</summary>
    public sealed class GroupAssignment
    {
        /// <summary>The id of the member.</summary>
        public required string MemberId { get; init; }

        /// <summary>The member assignment.</summary>
        public required byte[] Assignment { get; init; }
    }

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

        // v5+ (KIP-559)
        if (ApiVersion >= 5)
        {
            writer.WriteString(ProtocolType, flexible);
            writer.WriteString(ProtocolName, flexible);
        }

        writer.WriteArray(Assignments, flexible, assignment =>
        {
            writer.WriteString(assignment.MemberId, flexible);
            writer.WriteBytes(assignment.Assignment, flexible);
            writer.WriteNoTaggedFields(flexible);
        });
        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static SyncGroupRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        // Version 4+ uses flexible format (compact strings/arrays)
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.SyncGroup, apiVersion);

        var groupId = isFlexible ? reader.ReadCompactString() : reader.ReadString();
        var generationId = reader.ReadInt32();
        var memberId = isFlexible ? reader.ReadCompactString() : reader.ReadString();

        string? groupInstanceId = apiVersion >= 3
            ? (isFlexible ? reader.ReadCompactString() : reader.ReadString())
            : null;

        // ProtocolType and ProtocolName (v5+, KIP-559) come before the assignments. Unread, the
        // assignments array was read from the protocol type, and a Java consumer's SyncGroup v5 failed.
        string? protocolType = null, protocolName = null;
        if (apiVersion >= 5)
        {
            protocolType = reader.ReadCompactString();
            protocolName = reader.ReadCompactString();
        }

        GroupAssignment[] assignments;
        if (isFlexible)
        {
            // Compact array: length+1 as varint, then elements
            assignments = reader.ReadCompactArray(() =>
            {
                var assignmentMemberId = reader.ReadCompactString();
                var assignment = reader.ReadCompactBytes();

                // Skip tagged fields for each assignment
                var assignmentTags = reader.ReadVarInt();
                for (int j = 0; j < assignmentTags; j++)
                {
                    var tag = reader.ReadVarInt();
                    var size = reader.ReadVarInt();
                    reader.Skip(size);
                }

                return new GroupAssignment
                {
                    MemberId = assignmentMemberId ?? string.Empty,
                    Assignment = assignment ?? Array.Empty<byte>()
                };
            });
        }
        else
        {
            // Regular array: length as int32, then elements
            assignments = reader.ReadArray(() =>
            {
                var assignmentMemberId = reader.ReadString();
                var assignment = reader.ReadBytes();
                return new GroupAssignment
                {
                    MemberId = assignmentMemberId ?? string.Empty,
                    Assignment = assignment ?? Array.Empty<byte>()
                };
            });
        }

        // Skip tagged fields for flexible versions
        if (isFlexible)
        {
            var taggedFieldCount = reader.ReadVarInt();
            for (int i = 0; i < taggedFieldCount; i++)
            {
                var tag = reader.ReadVarInt();
                var size = reader.ReadVarInt();
                reader.Skip(size);
            }
        }

        return new SyncGroupRequest
        {
            ApiKey = ApiKey.SyncGroup,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            GroupId = groupId ?? string.Empty,
            GenerationId = generationId,
            MemberId = memberId ?? string.Empty,
            GroupInstanceId = groupInstanceId,
            ProtocolType = protocolType,
            ProtocolName = protocolName,
            Assignments = assignments
        };
    }
}

/// <summary>
/// SyncGroup response
/// </summary>
public sealed class SyncGroupResponse : KafkaResponse
{
    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <summary>v5+: the group's protocol type; the client checks it against the one it joined with.</summary>
    public string? ProtocolType { get; init; }

    /// <summary>v5+: the group's chosen protocol; the client checks it against the one it joined with.</summary>
    public string? ProtocolName { get; init; }

    /// <summary>The member assignment.</summary>
    public required byte[] Assignment { get; init; }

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
        // Version 0: error_code, assignment
        // Version 1+: throttle_time_ms, error_code, assignment
        // Version 4+: Flexible format with compact bytes and tagged fields

        if (ApiVersion >= 1)
        {
            writer.WriteInt32(0); // ThrottleTimeMs
        }

        writer.WriteInt16((short)ErrorCode);

        if (ApiVersion >= 5)
        {
            writer.WriteCompactString(ProtocolType);
            writer.WriteCompactString(ProtocolName);
        }

        // Assignment - use compact bytes for v4+
        if (isFlexible)
        {
            writer.WriteCompactBytes(Assignment);
        }
        else
        {
            writer.WriteBytes(Assignment);
        }

        // Body tagged fields for flexible versions (v4+)
        if (isFlexible)
        {
            writer.WriteVarInt(0); // No body tagged fields
        }
    }
}
