using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker asking the leader of partitions for their offsets (#299), to describe topics whose data it does not have
/// itself. The answer is a <see cref="LeaderOffsetsResponsePayload"/>.
/// </summary>
public readonly record struct LeaderOffsetsPayload(IReadOnlyList<TopicPartition> Partitions) : ISerializablePayload<LeaderOffsetsPayload>
{
    // An empty topic name's length, and the partition.
    private const int SmallestEntry = 2 + 4;

    /// <inheritdoc/>
    public static LeaderOffsetsPayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        if (count < 0 || count > reader.Remaining / SmallestEntry)
            throw new InvalidDataException($"Corrupt inter-broker payload: {count} partitions in {reader.Remaining} remaining bytes");

        var partitions = new List<TopicPartition>(count);
        for (var i = 0; i < count; i++)
            partitions.Add(InterBrokerWire.ReadTopicPartition(ref reader));
        return new(partitions);
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Partitions.Count);
        foreach (var partition in Partitions)
            InterBrokerWire.Write(ref writer, partition);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Partitions.Count);
        foreach (var partition in Partitions)
            InterBrokerWire.Write(writer, partition);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 4 + Partitions.Sum(InterBrokerWire.SizeOf);
}

/// <summary>The offsets of those partitions of a <see cref="LeaderOffsetsPayload"/> the broker asked leads.</summary>
public readonly record struct LeaderOffsetsResponsePayload(IReadOnlyList<KeyValuePair<TopicPartition, PartitionOffsets>> Offsets)
    : ISerializablePayload<LeaderOffsetsResponsePayload>
{
    private const int SmallestEntry = 2 + 4 + 8 + 8;

    /// <inheritdoc/>
    public static LeaderOffsetsResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        if (count < 0 || count > reader.Remaining / SmallestEntry)
            throw new InvalidDataException($"Corrupt inter-broker payload: {count} offsets in {reader.Remaining} remaining bytes");

        var offsets = new List<KeyValuePair<TopicPartition, PartitionOffsets>>(count);
        for (var i = 0; i < count; i++)
            offsets.Add(new(InterBrokerWire.ReadTopicPartition(ref reader), new PartitionOffsets(reader.ReadInt64(), reader.ReadInt64())));
        return new(offsets);
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Offsets.Count);
        foreach (var (partition, offsets) in Offsets)
        {
            InterBrokerWire.Write(ref writer, partition);
            writer.WriteInt64(offsets.LogStartOffset);
            writer.WriteInt64(offsets.HighWatermark);
        }
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Offsets.Count);
        foreach (var (partition, offsets) in Offsets)
        {
            InterBrokerWire.Write(writer, partition);
            writer.WriteInt64(offsets.LogStartOffset);
            writer.WriteInt64(offsets.HighWatermark);
        }
    }

    /// <inheritdoc/>
    public int EstimateSize() => 4 + Offsets.Sum(o => InterBrokerWire.SizeOf(o.Key) + 8 + 8);
}
