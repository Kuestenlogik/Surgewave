namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka ListGroups request (API Key 16)
/// Lists all consumer groups on the broker.
/// </summary>
public sealed class ListGroupsRequest : KafkaRequest
{
    /// <summary>The states of the groups we want to list. If empty, all groups are returned with their state.</summary>
    public List<string>? StatesFilter { get; init; } // v4+

    /// <summary>v5+: the group types to list (classic, consumer, share, streams); empty means all.</summary>
    public List<string> TypesFilter { get; init; } = [];

    /// <summary>v6+ (KIP-1388): only groups with at least one committed offset are listed.</summary>
    public bool RequireCommittedOffsets { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        if (ApiVersion >= 4)
        {
            writer.WriteArray(StatesFilter ?? [], flexible, state => writer.WriteString(state, flexible));
        }

        if (ApiVersion >= 5)
        {
            writer.WriteArray(TypesFilter, flexible, type => writer.WriteString(type, flexible));
        }

        if (ApiVersion >= 6)
        {
            writer.WriteBoolean(RequireCommittedOffsets);
        }

        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static ListGroupsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        var typesFilter = new List<string>();
        var requireCommittedOffsets = false;
        bool isFlexible = apiVersion >= 3;
        List<string>? statesFilter = null;

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            // v4+ has StatesFilter
            if (apiVersion >= 4)
            {
                var stateCount = protocolReader.ReadVarInt() - 1;
                if (stateCount > 0)
                {
                    statesFilter = new List<string>();
                    for (int i = 0; i < stateCount; i++)
                    {
                        var state = protocolReader.ReadCompactString();
                        if (state != null)
                        {
                            statesFilter.Add(state);
                        }
                    }
                }
            }

            // v5+ has TypesFilter (KIP-848); unread, the filter's length was taken for the tagged-field count.
            if (apiVersion >= 5)
            {
                var typeCount = protocolReader.ReadVarInt() - 1;
                for (int i = 0; i < typeCount; i++)
                {
                    var type = protocolReader.ReadCompactString();
                    if (type != null)
                    {
                        typesFilter.Add(type);
                    }
                }
            }

            // v6+ has RequireCommittedOffsets (KIP-1388).
            if (apiVersion >= 6)
                requireCommittedOffsets = protocolReader.ReadBoolean();

            protocolReader.SkipTaggedFields();
        }
        // v0-v2 have no body

        return new ListGroupsRequest
        {
            ApiKey = ApiKey.ListGroups,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            StatesFilter = statesFilter,
            TypesFilter = typesFilter,
            RequireCommittedOffsets = requireCommittedOffsets,
        };
    }
}

/// <summary>
/// Kafka ListGroups response
/// </summary>
public sealed class ListGroupsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; } // v1+

    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <summary>Each group in the response.</summary>
    public required List<ListedGroup> Groups { get; init; }

    /// <summary>A group, as the response carries it.</summary>
    public sealed class ListedGroup
    {
        /// <summary>The group ID.</summary>
        public required string GroupId { get; init; }

        /// <summary>The group protocol type.</summary>
        public required string ProtocolType { get; init; }

        /// <summary>The group state name.</summary>
        public string? GroupState { get; init; } // v4+

        /// <summary>v5+: the group's type — classic, consumer, share or streams (KIP-848).</summary>
        public string GroupType { get; init; } = "classic";
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 3;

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

        writer.WriteInt16((short)ErrorCode);

        if (isFlexible)
        {
            writer.WriteVarInt(Groups.Count + 1); // COMPACT_ARRAY
            foreach (var group in Groups)
            {
                writer.WriteCompactString(group.GroupId);
                writer.WriteCompactString(group.ProtocolType);
                if (ApiVersion >= 4)
                {
                    writer.WriteCompactString(group.GroupState);
                }
                if (ApiVersion >= 5)
                {
                    // Missing, a v5 client read the group's tagged fields as its type.
                    writer.WriteCompactString(group.GroupType);
                }
                writer.WriteVarInt(0); // group tagged fields
            }
        }
        else
        {
            writer.WriteInt32(Groups.Count);
            foreach (var group in Groups)
            {
                writer.WriteString(group.GroupId);
                writer.WriteString(group.ProtocolType);
            }
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // response tagged fields
        }
    }
}
