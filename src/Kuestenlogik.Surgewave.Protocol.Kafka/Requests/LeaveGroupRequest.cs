namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// LeaveGroup request - Leave a consumer group
/// </summary>
public sealed class LeaveGroupRequest : KafkaRequest
{
    /// <summary>The ID of the group to leave.</summary>
    public required string GroupId { get; init; }

    /// <summary>The member ID to remove from the group.</summary>
    public required string MemberId { get; init; }

    /// <summary>List of leaving member identities.</summary>
    public MemberIdentity[] Members { get; init; } = [];

    /// <summary>A member, as the request carries it.</summary>
    public sealed class MemberIdentity
    {
        /// <summary>The member ID to remove from the group.</summary>
        public required string MemberId { get; init; }

        /// <summary>The group instance ID to remove from the group.</summary>
        public string? GroupInstanceId { get; init; }

        /// <summary>v5+: why the member leaves, for the broker's log (KIP-800).</summary>
        public string? Reason { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteString(GroupId, flexible);

        // v3+: a list of members in place of the single member id (KIP-345)
        if (ApiVersion >= 3)
        {
            writer.WriteArray(Members, flexible, member =>
            {
                writer.WriteString(member.MemberId, flexible);
                writer.WriteString(member.GroupInstanceId, flexible);
                if (ApiVersion >= 5)
                {
                    writer.WriteString(member.Reason, flexible);
                }

                writer.WriteNoTaggedFields(flexible);
            });
        }
        else
        {
            writer.WriteString(MemberId, flexible);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static LeaveGroupRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.LeaveGroup, apiVersion);

        var groupId = isFlexible ? reader.ReadCompactString() : reader.ReadString();
        string? memberId = null;
        MemberIdentity[] members = [];

        if (apiVersion >= 3)
        {
            // V3+ uses members array instead of single member
            if (isFlexible)
            {
                members = reader.ReadCompactArray(() =>
                {
                    var mId = reader.ReadCompactString();
                    var groupInstanceId = reader.ReadCompactString();
                    // Reason (v5+) before the member's tagged fields. Unread, it was taken for the
                    // tagged-field count, and a Java consumer's LeaveGroup v5 failed to parse.
                    var reason = apiVersion >= 5 ? reader.ReadCompactString() : null;

                    // Skip tagged fields
                    var tagCount = reader.ReadVarInt();
                    for (int j = 0; j < tagCount; j++)
                    {
                        var tag = reader.ReadVarInt();
                        var size = reader.ReadVarInt();
                        reader.Skip(size);
                    }

                    return new MemberIdentity
                    {
                        MemberId = mId ?? string.Empty,
                        GroupInstanceId = groupInstanceId,
                        Reason = reason
                    };
                });
            }
            else
            {
                members = reader.ReadArray(() =>
                {
                    var mId = reader.ReadString();
                    var groupInstanceId = reader.ReadString();
                    return new MemberIdentity
                    {
                        MemberId = mId ?? string.Empty,
                        GroupInstanceId = groupInstanceId
                    };
                });
            }
        }
        else
        {
            // V0-2 uses single member_id field
            memberId = isFlexible ? reader.ReadCompactString() : reader.ReadString();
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

        return new LeaveGroupRequest
        {
            ApiKey = ApiKey.LeaveGroup,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            GroupId = groupId ?? string.Empty,
            MemberId = memberId ?? string.Empty,
            Members = members
        };
    }
}

/// <summary>
/// LeaveGroup response
/// </summary>
public sealed class LeaveGroupResponse : KafkaResponse
{
    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <summary>List of leaving member responses.</summary>
    public MemberResponse[] Members { get; init; } = [];

    /// <summary>A member and its outcome, as the response carries it.</summary>
    public sealed class MemberResponse
    {
        /// <summary>The member ID to remove from the group.</summary>
        public required string MemberId { get; init; }

        /// <summary>The group instance ID to remove from the group.</summary>
        public string? GroupInstanceId { get; init; }

        /// <summary>The error code, or 0 if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.LeaveGroup, ApiVersion);

        // Response header
        writer.WriteInt32(CorrelationId);
        if (isFlexible)
        {
            writer.WriteVarInt(0); // Response header tagged fields
        }

        if (ApiVersion >= 1)
        {
            writer.WriteInt32(0); // ThrottleTimeMs
        }

        writer.WriteInt16((short)ErrorCode);

        if (ApiVersion >= 3)
        {
            // V3+ includes members array with per-member error codes
            if (isFlexible)
            {
                writer.WriteVarInt(Members.Length + 1);
                foreach (var member in Members)
                {
                    writer.WriteCompactString(member.MemberId);
                    writer.WriteCompactString(member.GroupInstanceId);
                    writer.WriteInt16((short)member.ErrorCode);
                    writer.WriteVarInt(0); // Tagged fields
                }
            }
            else
            {
                writer.WriteArray(Members, member =>
                {
                    writer.WriteString(member.MemberId);
                    writer.WriteString(member.GroupInstanceId);
                    writer.WriteInt16((short)member.ErrorCode);
                });
            }
        }

        // Tagged fields for flexible versions
        if (isFlexible)
        {
            writer.WriteVarInt(0);
        }
    }
}
