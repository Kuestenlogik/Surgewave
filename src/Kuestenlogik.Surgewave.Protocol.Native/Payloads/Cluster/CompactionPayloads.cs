namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

/// <summary>
/// Wire format for TriggerLogCompaction response.
/// </summary>
public readonly record struct CompactionResultPayload
{
    /// <summary>Whether it worked.</summary>
    public bool Success { get; init; }

    /// <summary>Records that were removed.</summary>
    public long RecordsRemoved { get; init; }

    /// <summary>Bytes that were removed.</summary>
    public long BytesRemoved { get; init; }

    /// <summary>Segments that were compacted.</summary>
    public int SegmentsCompacted { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CompactionResultPayload Read(ref SurgewavePayloadReader reader)
    {
        return new CompactionResultPayload
        {
            Success = reader.ReadUInt8() != 0,
            RecordsRemoved = reader.ReadInt64(),
            BytesRemoved = reader.ReadInt64(),
            SegmentsCompacted = reader.ReadInt32()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt8(Success ? (byte)1 : (byte)0);
        writer.WriteInt64(RecordsRemoved);
        writer.WriteInt64(BytesRemoved);
        writer.WriteInt32(SegmentsCompacted);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt8(Success ? (byte)1 : (byte)0);
        writer.WriteInt64(RecordsRemoved);
        writer.WriteInt64(BytesRemoved);
        writer.WriteInt32(SegmentsCompacted);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() => 1 + 8 + 8 + 4; // Success + RecordsRemoved + BytesRemoved + SegmentsCompacted
}

/// <summary>
/// Wire format for topic compaction status in GetCompactionStatus response.
/// </summary>
public readonly record struct TopicCompactionStatusPayload
{
    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; init; }

    /// <summary>How old records are removed: <c>delete</c>, <c>compact</c> or both.</summary>
    public string CleanupPolicy { get; init; }

    /// <summary>How many segments the log has.</summary>
    public int SegmentCount { get; init; }

    /// <summary>Size of the log in bytes.</summary>
    public long TotalBytes { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static TopicCompactionStatusPayload Read(ref SurgewavePayloadReader reader)
    {
        return new TopicCompactionStatusPayload
        {
            Topic = reader.ReadString() ?? string.Empty,
            PartitionCount = reader.ReadInt32(),
            CleanupPolicy = reader.ReadString() ?? string.Empty,
            SegmentCount = reader.ReadInt32(),
            TotalBytes = reader.ReadInt64()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(PartitionCount);
        writer.WriteString(CleanupPolicy);
        writer.WriteInt32(SegmentCount);
        writer.WriteInt64(TotalBytes);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(PartitionCount);
        writer.WriteString(CleanupPolicy);
        writer.WriteInt32(SegmentCount);
        writer.WriteInt64(TotalBytes);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(Topic ?? "") +         // Topic
        4 +                                                                // PartitionCount
        2 + System.Text.Encoding.UTF8.GetByteCount(CleanupPolicy ?? "") + // CleanupPolicy
        4 +                                                                // SegmentCount
        8;                                                                 // TotalBytes
}

/// <summary>
/// Wire format for GetCompactionStatus response.
/// </summary>
public readonly record struct CompactionStatusPayload
{
    /// <summary>The topics.</summary>
    public IReadOnlyList<TopicCompactionStatusPayload> Topics { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CompactionStatusPayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        var topics = new TopicCompactionStatusPayload[count];

        for (int i = 0; i < count; i++)
        {
            topics[i] = TopicCompactionStatusPayload.Read(ref reader);
        }

        return new CompactionStatusPayload { Topics = topics };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Topics.Count);
        foreach (var topic in Topics)
        {
            topic.Write(ref writer);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Topics.Count);
        foreach (var topic in Topics)
        {
            topic.WriteTo(writer);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        4 + Topics.Sum(t => t.EstimateSize()); // Count + all topics
}
