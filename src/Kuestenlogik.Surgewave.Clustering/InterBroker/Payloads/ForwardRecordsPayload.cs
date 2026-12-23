using System.Text;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker handing what a client of a payload protocol published — MQTT, AMQP, WebSocket, gRPC, REST, GraphQL — to
/// the leader of its partition (#335).
/// </summary>
/// <param name="Topic">The name of the topic.</param>
/// <param name="Partition">The partition.</param>
/// <param name="RecordBatch">One record batch (magic 2), whose offset the leader gives it.</param>
public readonly record struct ForwardRecordsPayload(string Topic, int Partition, ReadOnlyMemory<byte> RecordBatch)
    : ISerializablePayload<ForwardRecordsPayload>
{
    /// <inheritdoc/>
    public static ForwardRecordsPayload Read(ref SurgewavePayloadReader reader)
        => new(reader.ReadString() ?? string.Empty, reader.ReadInt32(), reader.ReadBytes().ToArray());

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteBytes(RecordBatch.Span);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteInt32(RecordBatch.Length);
        writer.WriteBytes(RecordBatch.Span);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + Encoding.UTF8.GetByteCount(Topic) + 4 + 4 + RecordBatch.Length;
}

/// <summary>The leader's answer: where the batch was appended, or why it was not.</summary>
/// <param name="Status">The outcome.</param>
/// <param name="BaseOffset">The offset of the batch's first record; -1 when it was not appended.</param>
public readonly record struct ForwardRecordsResponsePayload(ClusterRpcStatus Status, long BaseOffset)
    : ISerializablePayload<ForwardRecordsResponsePayload>
{
    /// <inheritdoc/>
    public static ForwardRecordsResponsePayload Read(ref SurgewavePayloadReader reader)
        => new((ClusterRpcStatus)reader.ReadInt16(), reader.ReadInt64());

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt16((short)Status);
        writer.WriteInt64(BaseOffset);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt16((short)Status);
        writer.WriteInt64(BaseOffset);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + 8;
}
