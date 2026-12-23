namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka DescribeGroups request (API Key 15)
/// Returns details about consumer groups including members and their assignments.
/// </summary>
public sealed class DescribeGroupsRequest : KafkaRequest
{
    /// <summary>The ids of the groups.</summary>
    public required List<string> GroupIds { get; init; }

    /// <summary>Whether to include authorized operations.</summary>
    public bool IncludeAuthorizedOperations { get; init; } // v3+

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(GroupIds, flexible, groupId => writer.WriteString(groupId, flexible));

        if (ApiVersion >= 3)
        {
            writer.WriteBoolean(IncludeAuthorizedOperations);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static DescribeGroupsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 5;
        var groupIds = new List<string>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var groupCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < groupCount; i++)
            {
                var groupId = protocolReader.ReadCompactString();
                if (groupId != null)
                {
                    groupIds.Add(groupId);
                }
            }

            var includeAuthorizedOperations = apiVersion >= 3 && protocolReader.ReadInt8() != 0;
            protocolReader.ReadVarInt(); // tagged fields

            return new DescribeGroupsRequest
            {
                ApiKey = ApiKey.DescribeGroups,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                GroupIds = groupIds,
                IncludeAuthorizedOperations = includeAuthorizedOperations
            };
        }
        else
        {
            var groupCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < groupCount; i++)
            {
                groupIds.Add(BinaryHelpers.ReadString(reader));
            }

            var includeAuthorizedOperations = apiVersion >= 3 && reader.BaseStream.Position < reader.BaseStream.Length && reader.ReadByte() != 0;

            return new DescribeGroupsRequest
            {
                ApiKey = ApiKey.DescribeGroups,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                GroupIds = groupIds,
                IncludeAuthorizedOperations = includeAuthorizedOperations
            };
        }
    }
}

/// <summary>
/// Kafka DescribeGroups response
/// </summary>
public sealed class DescribeGroupsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; } // v1+

    /// <summary>Each described group.</summary>
    public required List<DescribedGroup> Groups { get; init; }

    /// <summary>A group, as the response carries it.</summary>
    public sealed class DescribedGroup
    {
        /// <summary>v6+: the message for ErrorCode, null when there is none.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The describe error, or 0 if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The group ID string.</summary>
        public required string GroupId { get; init; }

        /// <summary>The group state string, or the empty string.</summary>
        public required string GroupState { get; init; }

        /// <summary>The group protocol type, or the empty string.</summary>
        public required string ProtocolType { get; init; }

        /// <summary>The group protocol data, or the empty string.</summary>
        public required string ProtocolData { get; init; }

        /// <summary>The group members.</summary>
        public required List<GroupMember> Members { get; init; }

        /// <summary>32-bit bitfield to represent authorized operations for this group.</summary>
        public int AuthorizedOperations { get; init; } // v3+
    }

    /// <summary>A group member, as the response carries it.</summary>
    public sealed class GroupMember
    {
        /// <summary>The member id.</summary>
        public required string MemberId { get; init; }

        /// <summary>The unique identifier of the consumer instance provided by end user.</summary>
        public string? GroupInstanceId { get; init; } // v4+

        /// <summary>The client ID used in the member's latest join group request.</summary>
        public required string ClientId { get; init; }

        /// <summary>The client host.</summary>
        public required string ClientHost { get; init; }

        /// <summary>The metadata corresponding to the current group protocol in use.</summary>
        public required byte[] MemberMetadata { get; init; }

        /// <summary>The current assignment provided by the group leader.</summary>
        public required byte[] MemberAssignment { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 5;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // header tagged fields
        }

        // ThrottleTimeMs (v1+)
        if (ApiVersion >= 1)
        {
            writer.WriteInt32(ThrottleTimeMs);
        }

        if (isFlexible)
        {
            writer.WriteVarInt(Groups.Count + 1); // COMPACT_ARRAY
            foreach (var group in Groups)
            {
                writer.WriteInt16((short)group.ErrorCode);
                if (ApiVersion >= 6)
                {
                    // v6+ (KIP-1043): the error's message. Missing, a v6 client read the group id from here and
                    // everything after it shifted.
                    writer.WriteCompactString(group.ErrorMessage);
                }
                writer.WriteCompactString(group.GroupId);
                writer.WriteCompactString(group.GroupState);
                writer.WriteCompactString(group.ProtocolType);
                writer.WriteCompactString(group.ProtocolData);

                writer.WriteVarInt(group.Members.Count + 1); // COMPACT_ARRAY
                foreach (var member in group.Members)
                {
                    writer.WriteCompactString(member.MemberId);
                    if (ApiVersion >= 4)
                    {
                        writer.WriteCompactString(member.GroupInstanceId);
                    }
                    writer.WriteCompactString(member.ClientId);
                    writer.WriteCompactString(member.ClientHost);
                    writer.WriteCompactBytes(member.MemberMetadata);
                    writer.WriteCompactBytes(member.MemberAssignment);
                    writer.WriteVarInt(0); // member tagged fields
                }

                if (ApiVersion >= 3)
                {
                    writer.WriteInt32(group.AuthorizedOperations);
                }
                writer.WriteVarInt(0); // group tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Groups.Count);
            foreach (var group in Groups)
            {
                writer.WriteInt16((short)group.ErrorCode);
                writer.WriteString(group.GroupId);
                writer.WriteString(group.GroupState);
                writer.WriteString(group.ProtocolType);
                writer.WriteString(group.ProtocolData);

                writer.WriteInt32(group.Members.Count);
                foreach (var member in group.Members)
                {
                    writer.WriteString(member.MemberId);
                    if (ApiVersion >= 4)
                    {
                        writer.WriteString(member.GroupInstanceId);
                    }
                    writer.WriteString(member.ClientId);
                    writer.WriteString(member.ClientHost);
                    writer.WriteBytes(member.MemberMetadata);
                    writer.WriteBytes(member.MemberAssignment);
                }

                if (ApiVersion >= 3)
                {
                    writer.WriteInt32(group.AuthorizedOperations);
                }
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
