using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker asking the controller to elect a partition's leader (#297): only the controller elects, so a broker that
/// is asked for an election hands the request on. The answer is the generic status frame.
/// </summary>
/// <param name="Topic">The name of the topic.</param>
/// <param name="Partition">The partition.</param>
/// <param name="Unclean">
/// Whether a live replica that is not in sync may lead where no in-sync one can (#253); otherwise the preferred
/// replica is to lead again.
/// </param>
public readonly record struct ElectLeaderPayload(string Topic, int Partition, bool Unclean) : ISerializablePayload<ElectLeaderPayload>
{
    /// <inheritdoc/>
    public static ElectLeaderPayload Read(ref SurgewavePayloadReader reader)
        => new(reader.ReadString() ?? string.Empty, reader.ReadInt32(), reader.ReadBoolean());

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteBoolean(Unclean);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);
        writer.WriteBoolean(Unclean);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + System.Text.Encoding.UTF8.GetByteCount(Topic) + 4 + 1;
}
