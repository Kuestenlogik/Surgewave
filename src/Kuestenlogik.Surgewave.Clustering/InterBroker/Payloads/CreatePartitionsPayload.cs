using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker asking the controller to add partitions to a topic (#321): only the controller writes to the metadata
/// log, so a broker that is asked for more partitions hands the request on, as it hands on a topic's creation
/// (<see cref="CreateTopicPayload"/>). The answer is the generic status frame.
/// </summary>
/// <param name="Topic">The name of the topic.</param>
/// <param name="TotalPartitions">The topic's partition count after the change.</param>
/// <param name="ReplicaAssignment">
/// The replicas of each new partition as the client chose them, the preferred leader first; empty to have the
/// controller place them.
/// </param>
public readonly record struct CreatePartitionsPayload(
    string Topic, int TotalPartitions, IReadOnlyList<IReadOnlyList<int>> ReplicaAssignment)
    : ISerializablePayload<CreatePartitionsPayload>
{
    /// <inheritdoc/>
    public static CreatePartitionsPayload Read(ref SurgewavePayloadReader reader)
    {
        var topic = reader.ReadString() ?? string.Empty;
        var totalPartitions = reader.ReadInt32();
        var partitionCount = reader.ReadInt32();
        var assignment = new IReadOnlyList<int>[partitionCount];
        for (var p = 0; p < partitionCount; p++)
        {
            var replicaCount = reader.ReadInt32();
            var replicas = new int[replicaCount];
            for (var r = 0; r < replicaCount; r++)
                replicas[r] = reader.ReadInt32();
            assignment[p] = replicas;
        }
        return new(topic, totalPartitions, assignment);
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(TotalPartitions);
        writer.WriteInt32(ReplicaAssignment.Count);
        foreach (var replicas in ReplicaAssignment)
        {
            writer.WriteInt32(replicas.Count);
            foreach (var brokerId in replicas)
                writer.WriteInt32(brokerId);
        }
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(TotalPartitions);
        writer.WriteInt32(ReplicaAssignment.Count);
        foreach (var replicas in ReplicaAssignment)
        {
            writer.WriteInt32(replicas.Count);
            foreach (var brokerId in replicas)
                writer.WriteInt32(brokerId);
        }
    }

    /// <inheritdoc/>
    public int EstimateSize()
        => 2 + System.Text.Encoding.UTF8.GetByteCount(Topic) + 4
            + 4 + ReplicaAssignment.Sum(replicas => 4 + 4 * replicas.Count);
}
