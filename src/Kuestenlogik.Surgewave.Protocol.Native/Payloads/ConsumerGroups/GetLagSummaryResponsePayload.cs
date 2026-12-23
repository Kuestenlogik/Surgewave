namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

/// <summary>
/// Wire format for GetLagSummary response.
/// </summary>
public readonly record struct GetLagSummaryResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>How many groups there are.</summary>
    public int GroupCount { get; init; }

    /// <summary>How many groups are far behind.</summary>
    public int GroupsWithHighLag { get; init; }

    /// <summary>Records that have not been read, over all partitions.</summary>
    public long TotalLag { get; init; }

    /// <summary>Records the slowest group has not read.</summary>
    public long MaxLag { get; init; }

    /// <summary>Id of the slowest group; null when there is none.</summary>
    public string? MaxLagGroup { get; init; }

    /// <summary>The groups.</summary>
    public LagSummaryGroupPayload[] Groups { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetLagSummaryResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var errorCode = reader.ReadUInt16();
        var groupCount = reader.ReadInt32();
        var groupsWithHighLag = reader.ReadInt32();
        var totalLag = reader.ReadInt64();
        var maxLag = reader.ReadInt64();
        var maxLagGroup = reader.ReadString();
        var groupArrayCount = reader.ReadInt16();

        var groups = new LagSummaryGroupPayload[groupArrayCount];
        for (int i = 0; i < groupArrayCount; i++)
        {
            groups[i] = new LagSummaryGroupPayload
            {
                GroupId = reader.ReadString() ?? "",
                State = reader.ReadString() ?? "",
                TotalLag = reader.ReadInt64(),
                PartitionCount = reader.ReadInt32(),
                MemberCount = reader.ReadInt32()
            };
        }

        return new GetLagSummaryResponsePayload
        {
            ErrorCode = errorCode,
            GroupCount = groupCount,
            GroupsWithHighLag = groupsWithHighLag,
            TotalLag = totalLag,
            MaxLag = maxLag,
            MaxLagGroup = maxLagGroup,
            Groups = groups
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(GroupCount);
        writer.WriteInt32(GroupsWithHighLag);
        writer.WriteInt64(TotalLag);
        writer.WriteInt64(MaxLag);
        writer.WriteString(MaxLagGroup);
        writer.WriteInt16((short)(Groups?.Length ?? 0));

        if (Groups != null)
        {
            foreach (var group in Groups)
            {
                writer.WriteString(group.GroupId);
                writer.WriteString(group.State);
                writer.WriteInt64(group.TotalLag);
                writer.WriteInt32(group.PartitionCount);
                writer.WriteInt32(group.MemberCount);
            }
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(GroupCount);
        writer.WriteInt32(GroupsWithHighLag);
        writer.WriteInt64(TotalLag);
        writer.WriteInt64(MaxLag);
        writer.WriteString(MaxLagGroup ?? "");
        writer.WriteInt16((short)(Groups?.Length ?? 0));

        if (Groups != null)
        {
            foreach (var group in Groups)
            {
                writer.WriteString(group.GroupId);
                writer.WriteString(group.State);
                writer.WriteInt64(group.TotalLag);
                writer.WriteInt32(group.PartitionCount);
                writer.WriteInt32(group.MemberCount);
            }
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        var size = 2 + // ErrorCode
            4 + // GroupCount
            4 + // GroupsWithHighLag
            8 + // TotalLag
            8 + // MaxLag
            2 + System.Text.Encoding.UTF8.GetByteCount(MaxLagGroup ?? "") +
            2;  // Group array count

        if (Groups != null)
        {
            foreach (var group in Groups)
            {
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(group.GroupId ?? "");
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(group.State ?? "");
                size += 8 + 4 + 4; // TotalLag, PartitionCount, MemberCount
            }
        }

        return size;
    }
}

/// <summary>
/// Group summary info in GetLagSummary response.
/// </summary>
public readonly record struct LagSummaryGroupPayload
{
    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; }

    /// <summary>State it is in.</summary>
    public string State { get; init; }

    /// <summary>Records that have not been read, over all partitions.</summary>
    public long TotalLag { get; init; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; init; }

    /// <summary>How many members the group has.</summary>
    public int MemberCount { get; init; }
}
