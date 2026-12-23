namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

/// <summary>
/// Wire format for GetGroupLag response.
/// </summary>
public readonly record struct GetGroupLagResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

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

    /// <summary>The topics.</summary>
    public TopicLagPayload[] Topics { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetGroupLagResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var errorCode = reader.ReadUInt16();
        var groupId = reader.ReadString() ?? "";
        var state = reader.ReadString() ?? "";
        var totalLag = reader.ReadInt64();
        var partitionCount = reader.ReadInt32();
        var memberCount = reader.ReadInt32();
        var topicCount = reader.ReadInt16();

        var topics = new TopicLagPayload[topicCount];
        for (int i = 0; i < topicCount; i++)
        {
            var topic = reader.ReadString() ?? "";
            var topicLag = reader.ReadInt64();
            var partCount = reader.ReadInt16();

            var partitions = new PartitionLagPayload[partCount];
            for (int j = 0; j < partCount; j++)
            {
                partitions[j] = new PartitionLagPayload
                {
                    Partition = reader.ReadInt32(),
                    CommittedOffset = reader.ReadInt64(),
                    HighWatermark = reader.ReadInt64(),
                    Lag = reader.ReadInt64(),
                    LogStartOffset = reader.ReadInt64()
                };
            }

            topics[i] = new TopicLagPayload
            {
                Topic = topic,
                TotalLag = topicLag,
                Partitions = partitions
            };
        }

        return new GetGroupLagResponsePayload
        {
            ErrorCode = errorCode,
            GroupId = groupId,
            State = state,
            TotalLag = totalLag,
            PartitionCount = partitionCount,
            MemberCount = memberCount,
            Topics = topics
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteString(GroupId);
        writer.WriteString(State);
        writer.WriteInt64(TotalLag);
        writer.WriteInt32(PartitionCount);
        writer.WriteInt32(MemberCount);
        writer.WriteInt16((short)(Topics?.Length ?? 0));

        if (Topics != null)
        {
            foreach (var topic in Topics)
            {
                writer.WriteString(topic.Topic);
                writer.WriteInt64(topic.TotalLag);
                writer.WriteInt16((short)(topic.Partitions?.Length ?? 0));

                if (topic.Partitions != null)
                {
                    foreach (var partition in topic.Partitions)
                    {
                        writer.WriteInt32(partition.Partition);
                        writer.WriteInt64(partition.CommittedOffset);
                        writer.WriteInt64(partition.HighWatermark);
                        writer.WriteInt64(partition.Lag);
                        writer.WriteInt64(partition.LogStartOffset);
                    }
                }
            }
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteString(GroupId);
        writer.WriteString(State);
        writer.WriteInt64(TotalLag);
        writer.WriteInt32(PartitionCount);
        writer.WriteInt32(MemberCount);
        writer.WriteInt16((short)(Topics?.Length ?? 0));

        if (Topics != null)
        {
            foreach (var topic in Topics)
            {
                writer.WriteString(topic.Topic);
                writer.WriteInt64(topic.TotalLag);
                writer.WriteInt16((short)(topic.Partitions?.Length ?? 0));

                if (topic.Partitions != null)
                {
                    foreach (var partition in topic.Partitions)
                    {
                        writer.WriteInt32(partition.Partition);
                        writer.WriteInt64(partition.CommittedOffset);
                        writer.WriteInt64(partition.HighWatermark);
                        writer.WriteInt64(partition.Lag);
                        writer.WriteInt64(partition.LogStartOffset);
                    }
                }
            }
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        var size = 2 + // ErrorCode
            2 + System.Text.Encoding.UTF8.GetByteCount(GroupId ?? "") +
            2 + System.Text.Encoding.UTF8.GetByteCount(State ?? "") +
            8 + // TotalLag
            4 + // PartitionCount
            4 + // MemberCount
            2;  // Topic count

        if (Topics != null)
        {
            foreach (var topic in Topics)
            {
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(topic.Topic ?? "");
                size += 8; // TotalLag
                size += 2; // Partition count
                size += (topic.Partitions?.Length ?? 0) * (4 + 8 + 8 + 8 + 8); // Per partition
            }
        }

        return size;
    }
}

/// <summary>
/// Topic lag info in GetGroupLag response.
/// </summary>
public readonly record struct TopicLagPayload
{
    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; }

    /// <summary>Records that have not been read, over all partitions.</summary>
    public long TotalLag { get; init; }

    /// <summary>The partitions.</summary>
    public PartitionLagPayload[] Partitions { get; init; }
}

/// <summary>
/// Partition lag info in GetGroupLag response.
/// </summary>
public readonly record struct PartitionLagPayload
{
    /// <summary>Partition of the topic.</summary>
    public int Partition { get; init; }

    /// <summary>Offset the group goes on from.</summary>
    public long CommittedOffset { get; init; }

    /// <summary>Offset after the last record consumers may read.</summary>
    public long HighWatermark { get; init; }

    /// <summary>Records that have not been read.</summary>
    public long Lag { get; init; }

    /// <summary>Offset of the first record that is still there.</summary>
    public long LogStartOffset { get; init; }
}
