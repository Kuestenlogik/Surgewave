using Kuestenlogik.Surgewave.Protocol.Native.Payloads;

namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Transactions;

/// <summary>
/// Partition data for TxnOffsetCommit request.
/// </summary>
public readonly record struct TxnOffsetCommitPartition
{
    /// <summary>Partition of the topic.</summary>
    public int Partition { get; init; }

    /// <summary>Offset the group goes on from.</summary>
    public long CommittedOffset { get; init; }

    /// <summary>A note kept with the offset; null for none.</summary>
    public string? Metadata { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static TxnOffsetCommitPartition Read(ref SurgewavePayloadReader reader)
    {
        return new TxnOffsetCommitPartition
        {
            Partition = reader.ReadInt32(),
            CommittedOffset = reader.ReadInt64(),
            Metadata = reader.ReadString()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Partition);
        writer.WriteInt64(CommittedOffset);
        writer.WriteString(Metadata);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Partition);
        writer.WriteInt64(CommittedOffset);
        writer.WriteString(Metadata);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        4 +                                           // Partition
        8 +                                           // CommittedOffset
        2 + (Metadata != null ? System.Text.Encoding.UTF8.GetByteCount(Metadata) : 0); // Metadata
}

/// <summary>
/// Wire format for TxnOffsetCommit request.
/// Shared between broker (read) and client (write) to ensure consistency.
/// </summary>
public readonly record struct TxnOffsetCommitRequestPayload
{
    /// <summary>Id of the transactional producer.</summary>
    public string TransactionalId { get; init; }

    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; }

    /// <summary>Id of the producer.</summary>
    public long ProducerId { get; init; }

    /// <summary>Epoch of the producer, which shuts out older instances of it.</summary>
    public short ProducerEpoch { get; init; }

    /// <summary>Offsets to commit, by topic.</summary>
    public Dictionary<string, List<TxnOffsetCommitPartition>> Topics { get; init; }

    /// <summary>
    /// The member of the group that commits; null for none. The broker refuses one that the group has dropped, or left
    /// behind in an earlier generation (KIP-447). Not on the wire when null, as before there was one.
    /// </summary>
    public string? MemberId { get; init; }

    /// <summary>The generation of the group in which <see cref="MemberId"/> has its partitions.</summary>
    public int Generation { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static TxnOffsetCommitRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        var transactionalId = reader.ReadString() ?? string.Empty;
        var groupId = reader.ReadString() ?? string.Empty;
        var producerId = reader.ReadInt64();
        var producerEpoch = reader.ReadInt16();

        var topicCount = reader.ReadInt32();
        var topics = new Dictionary<string, List<TxnOffsetCommitPartition>>(topicCount);

        for (int i = 0; i < topicCount; i++)
        {
            var topic = reader.ReadString() ?? string.Empty;
            var partitionCount = reader.ReadInt32();
            var partitions = new List<TxnOffsetCommitPartition>(partitionCount);

            for (int j = 0; j < partitionCount; j++)
            {
                partitions.Add(TxnOffsetCommitPartition.Read(ref reader));
            }

            topics[topic] = partitions;
        }

        string? memberId = null;
        var generation = -1;
        if (reader.Remaining > 0)
        {
            memberId = reader.ReadString();
            generation = reader.ReadInt32();
        }

        return new TxnOffsetCommitRequestPayload
        {
            MemberId = memberId,
            Generation = generation,
            TransactionalId = transactionalId,
            GroupId = groupId,
            ProducerId = producerId,
            ProducerEpoch = producerEpoch,
            Topics = topics
        };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TransactionalId);
        writer.WriteString(GroupId);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
        writer.WriteInt32(Topics?.Count ?? 0);

        if (Topics != null)
        {
            foreach (var (topic, partitions) in Topics)
            {
                writer.WriteString(topic);
                writer.WriteInt32(partitions.Count);
                foreach (var partition in partitions)
                {
                    partition.Write(ref writer);
                }
            }
        }

        if (MemberId is not null)
        {
            writer.WriteString(MemberId);
            writer.WriteInt32(Generation);
        }
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TransactionalId);
        writer.WriteString(GroupId);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
        writer.WriteInt32(Topics?.Count ?? 0);

        if (Topics != null)
        {
            foreach (var (topic, partitions) in Topics)
            {
                writer.WriteString(topic);
                writer.WriteInt32(partitions.Count);
                foreach (var partition in partitions)
                {
                    partition.WriteTo(writer);
                }
            }
        }

        if (MemberId is not null)
        {
            writer.WriteString(MemberId);
            writer.WriteInt32(Generation);
        }
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize()
    {
        var size = 2 + System.Text.Encoding.UTF8.GetByteCount(TransactionalId ?? "") + // TransactionalId
                   2 + System.Text.Encoding.UTF8.GetByteCount(GroupId ?? "") +         // GroupId
                   8 +                                           // ProducerId
                   2 +                                           // ProducerEpoch
                   4;                                            // Topic count

        if (Topics != null)
        {
            foreach (var (topic, partitions) in Topics)
            {
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(topic); // Topic name
                size += 4;                                      // Partition count
                foreach (var partition in partitions)
                {
                    size += partition.EstimateSize();
                }
            }
        }

        if (MemberId is not null)
            size += 2 + System.Text.Encoding.UTF8.GetByteCount(MemberId) + 4;

        return size;
    }
}

/// <summary>
/// Wire format for TxnOffsetCommit response.
/// Shared between broker (write) and client (read) to ensure consistency.
/// </summary>
public readonly record struct TxnOffsetCommitResponsePayload
{
    /// <summary>What became of each partition, by topic.</summary>
    public Dictionary<string, List<PartitionResult>> Topics { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static TxnOffsetCommitResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var topicCount = reader.ReadInt32();
        var topics = new Dictionary<string, List<PartitionResult>>(topicCount);

        for (int i = 0; i < topicCount; i++)
        {
            var topic = reader.ReadString() ?? string.Empty;
            var partitionCount = reader.ReadInt32();
            var partitionResults = new List<PartitionResult>(partitionCount);

            for (int j = 0; j < partitionCount; j++)
            {
                partitionResults.Add(PartitionResult.Read(ref reader));
            }

            topics[topic] = partitionResults;
        }

        return new TxnOffsetCommitResponsePayload { Topics = topics };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Topics?.Count ?? 0);

        if (Topics != null)
        {
            foreach (var (topic, partitionResults) in Topics)
            {
                writer.WriteString(topic);
                writer.WriteInt32(partitionResults.Count);

                foreach (var partitionResult in partitionResults)
                {
                    partitionResult.Write(ref writer);
                }
            }
        }
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Topics?.Count ?? 0);

        if (Topics != null)
        {
            foreach (var (topic, partitionResults) in Topics)
            {
                writer.WriteString(topic);
                writer.WriteInt32(partitionResults.Count);

                foreach (var partitionResult in partitionResults)
                {
                    partitionResult.WriteTo(writer);
                }
            }
        }
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize()
    {
        var size = 4; // Topic count

        if (Topics != null)
        {
            foreach (var (topic, partitionResults) in Topics)
            {
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(topic); // Topic name
                size += 4;                                      // Partition count
                size += partitionResults.Count * (4 + 2);       // Partition + ErrorCode
            }
        }

        return size;
    }
}
