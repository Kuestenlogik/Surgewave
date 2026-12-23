using System.Text;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A share partition's leader handing undeliverable records to the leader of the dead letter topic's partition
/// (KIP-1191, #193), where Kafka's brokers send each other a Produce. The answer is the generic status frame.
/// </summary>
/// <param name="Topic">The name of the topic.</param>
/// <param name="Partition">The partition.</param>
/// <param name="RecordBatch">One record batch (magic 2).</param>
public readonly record struct DeadLettersPayload(string Topic, int Partition, ReadOnlyMemory<byte> RecordBatch)
    : ISerializablePayload<DeadLettersPayload>
{
    /// <inheritdoc/>
    public static DeadLettersPayload Read(ref SurgewavePayloadReader reader)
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
