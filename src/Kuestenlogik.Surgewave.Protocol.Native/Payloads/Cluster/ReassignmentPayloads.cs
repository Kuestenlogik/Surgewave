namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

/// <summary>
/// Wire format for partition reassignment request.
/// </summary>
public readonly record struct PartitionReassignmentRequestPayload
{
    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; }

    /// <summary>Partition of the topic.</summary>
    public int Partition { get; init; }

    /// <summary>Brokers that hold a copy, the preferred leader first.</summary>
    public IReadOnlyList<int> Replicas { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static PartitionReassignmentRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        var topic = reader.ReadString() ?? string.Empty;
        var partition = reader.ReadInt32();
        var replicaCount = reader.ReadInt32();
        var replicas = new int[replicaCount];

        for (int i = 0; i < replicaCount; i++)
        {
            replicas[i] = reader.ReadInt32();
        }

        return new PartitionReassignmentRequestPayload
        {
            Topic = topic,
            Partition = partition,
            Replicas = replicas
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteInt32(Replicas.Count);
        foreach (var replica in Replicas)
        {
            writer.WriteInt32(replica);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteInt32(Replicas.Count);
        foreach (var replica in Replicas)
        {
            writer.WriteInt32(replica);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(Topic ?? "") + // Topic
        4 +                                                        // Partition
        4 +                                                        // Replicas count
        Replicas.Count * 4;                                        // Replicas
}

/// <summary>
/// Wire format for AlterPartitionReassignments request.
/// </summary>
public readonly record struct AlterReassignmentsRequestPayload
{
    /// <summary>The partitions and where they go.</summary>
    public IReadOnlyList<PartitionReassignmentRequestPayload> Reassignments { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static AlterReassignmentsRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        var reassignments = new PartitionReassignmentRequestPayload[count];

        for (int i = 0; i < count; i++)
        {
            reassignments[i] = PartitionReassignmentRequestPayload.Read(ref reader);
        }

        return new AlterReassignmentsRequestPayload { Reassignments = reassignments };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Reassignments.Count);
        foreach (var r in Reassignments)
        {
            r.Write(ref writer);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Reassignments.Count);
        foreach (var r in Reassignments)
        {
            r.WriteTo(writer);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        4 + Reassignments.Sum(r => r.EstimateSize()); // Count + all reassignments
}

/// <summary>
/// Wire format for AlterPartitionReassignments response.
/// </summary>
public readonly record struct AlterReassignmentsResponsePayload
{
    /// <summary>Whether it worked.</summary>
    public bool Success { get; init; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static AlterReassignmentsResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        return new AlterReassignmentsResponsePayload
        {
            Success = reader.ReadUInt8() != 0,
            PartitionCount = reader.ReadInt32()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt8(Success ? (byte)1 : (byte)0);
        writer.WriteInt32(PartitionCount);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt8(Success ? (byte)1 : (byte)0);
        writer.WriteInt32(PartitionCount);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() => 1 + 4; // Success + PartitionCount
}

/// <summary>
/// Reassignment status code.
/// </summary>
public enum ReassignmentStatus : byte
{
    /// <summary>It has not begun.</summary>
    Pending = 0,

    /// <summary>The new copies are being created.</summary>
    Adding = 1,

    /// <summary>The new copies are catching up.</summary>
    Syncing = 2,

    /// <summary>The old copies are being removed.</summary>
    Completing = 3,

    /// <summary>It is done.</summary>
    Completed = 4,

    /// <summary>It failed.</summary>
    Failed = 5,

    /// <summary>Somebody called it off.</summary>
    Cancelled = 6
}

/// <summary>
/// Wire format for partition reassignment status.
/// </summary>
public readonly record struct PartitionReassignmentStatusPayload
{
    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; }

    /// <summary>Partition of the topic.</summary>
    public int Partition { get; init; }

    /// <summary>How far it is.</summary>
    public ReassignmentStatus Status { get; init; }

    /// <summary>How much is done, in percent.</summary>
    public int ProgressPercent { get; init; }

    /// <summary>Brokers that held a copy before.</summary>
    public IReadOnlyList<int> OriginalReplicas { get; init; }

    /// <summary>Brokers that hold a copy afterwards.</summary>
    public IReadOnlyList<int> TargetReplicas { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static PartitionReassignmentStatusPayload Read(ref SurgewavePayloadReader reader)
    {
        var topic = reader.ReadString() ?? string.Empty;
        var partition = reader.ReadInt32();
        var status = (ReassignmentStatus)reader.ReadUInt8();
        var progressPercent = reader.ReadInt32();

        var originalCount = reader.ReadInt32();
        var originalReplicas = new int[originalCount];
        for (int i = 0; i < originalCount; i++)
        {
            originalReplicas[i] = reader.ReadInt32();
        }

        var targetCount = reader.ReadInt32();
        var targetReplicas = new int[targetCount];
        for (int i = 0; i < targetCount; i++)
        {
            targetReplicas[i] = reader.ReadInt32();
        }

        return new PartitionReassignmentStatusPayload
        {
            Topic = topic,
            Partition = partition,
            Status = status,
            ProgressPercent = progressPercent,
            OriginalReplicas = originalReplicas,
            TargetReplicas = targetReplicas
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteUInt8((byte)Status);
        writer.WriteInt32(ProgressPercent);

        writer.WriteInt32(OriginalReplicas.Count);
        foreach (var r in OriginalReplicas)
        {
            writer.WriteInt32(r);
        }

        writer.WriteInt32(TargetReplicas.Count);
        foreach (var r in TargetReplicas)
        {
            writer.WriteInt32(r);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteUInt8((byte)Status);
        writer.WriteInt32(ProgressPercent);

        writer.WriteInt32(OriginalReplicas.Count);
        foreach (var r in OriginalReplicas)
        {
            writer.WriteInt32(r);
        }

        writer.WriteInt32(TargetReplicas.Count);
        foreach (var r in TargetReplicas)
        {
            writer.WriteInt32(r);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(Topic ?? "") + // Topic
        4 +                                                        // Partition
        1 +                                                        // Status
        4 +                                                        // ProgressPercent
        4 + OriginalReplicas.Count * 4 +                          // OriginalReplicas
        4 + TargetReplicas.Count * 4;                             // TargetReplicas
}

/// <summary>
/// Wire format for ListPartitionReassignments response.
/// </summary>
public readonly record struct ListReassignmentsPayload
{
    /// <summary>The partitions and where they go.</summary>
    public IReadOnlyList<PartitionReassignmentStatusPayload> Reassignments { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static ListReassignmentsPayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        var reassignments = new PartitionReassignmentStatusPayload[count];

        for (int i = 0; i < count; i++)
        {
            reassignments[i] = PartitionReassignmentStatusPayload.Read(ref reader);
        }

        return new ListReassignmentsPayload { Reassignments = reassignments };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Reassignments.Count);
        foreach (var r in Reassignments)
        {
            r.Write(ref writer);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Reassignments.Count);
        foreach (var r in Reassignments)
        {
            r.WriteTo(writer);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        4 + Reassignments.Sum(r => r.EstimateSize()); // Count + all status entries
}
