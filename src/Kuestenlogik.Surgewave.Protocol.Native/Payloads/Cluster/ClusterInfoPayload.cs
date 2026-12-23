using Kuestenlogik.Surgewave.Protocol.Native.Payloads;

namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

/// <summary>
/// Wire format for GetClusterInfo response.
/// Shared between broker (write) and client (read) to ensure consistency.
/// </summary>
public readonly record struct ClusterInfoPayload
{
    /// <summary>Id of the broker.</summary>
    public int BrokerId { get; init; }

    /// <summary>Host clients reach the broker at.</summary>
    public string Host { get; init; }

    /// <summary>Port clients reach the broker at.</summary>
    public int Port { get; init; }

    /// <summary>Whether the broker is the controller.</summary>
    public bool IsController { get; init; }

    /// <summary>Broker that is the controller.</summary>
    public int ControllerId { get; init; }

    /// <summary>Epoch of the controller.</summary>
    public int ControllerEpoch { get; init; }

    /// <summary>Whether the broker leads the metadata log.</summary>
    public bool IsRaftLeader { get; init; }

    /// <summary>Term of the metadata log.</summary>
    public int RaftTerm { get; init; }

    /// <summary>How many topics there are.</summary>
    public int TopicCount { get; init; }

    /// <summary>How many partitions there are.</summary>
    public int TotalPartitions { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static ClusterInfoPayload Read(ref SurgewavePayloadReader reader)
    {
        return new ClusterInfoPayload
        {
            BrokerId = reader.ReadInt32(),
            Host = reader.ReadString() ?? string.Empty,
            Port = reader.ReadInt32(),
            IsController = reader.ReadUInt8() != 0,
            ControllerId = reader.ReadInt32(),
            ControllerEpoch = reader.ReadInt32(),
            IsRaftLeader = reader.ReadUInt8() != 0,
            RaftTerm = reader.ReadInt32(),
            TopicCount = reader.ReadInt32(),
            TotalPartitions = reader.ReadInt32()
        };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(BrokerId);
        writer.WriteString(Host);
        writer.WriteInt32(Port);
        writer.WriteUInt8(IsController ? (byte)1 : (byte)0);
        writer.WriteInt32(ControllerId);
        writer.WriteInt32(ControllerEpoch);
        writer.WriteUInt8(IsRaftLeader ? (byte)1 : (byte)0);
        writer.WriteInt32(RaftTerm);
        writer.WriteInt32(TopicCount);
        writer.WriteInt32(TotalPartitions);
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(BrokerId);
        writer.WriteString(Host);
        writer.WriteInt32(Port);
        writer.WriteUInt8(IsController ? (byte)1 : (byte)0);
        writer.WriteInt32(ControllerId);
        writer.WriteInt32(ControllerEpoch);
        writer.WriteUInt8(IsRaftLeader ? (byte)1 : (byte)0);
        writer.WriteInt32(RaftTerm);
        writer.WriteInt32(TopicCount);
        writer.WriteInt32(TotalPartitions);
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize() =>
        4 +                                           // BrokerId
        2 + System.Text.Encoding.UTF8.GetByteCount(Host ?? "") + // Host (length prefix + bytes)
        4 +                                           // Port
        1 +                                           // IsController
        4 +                                           // ControllerId
        4 +                                           // ControllerEpoch
        1 +                                           // IsRaftLeader
        4 +                                           // RaftTerm
        4 +                                           // TopicCount
        4;                                            // TotalPartitions
}
