using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker asking the controller to delete a topic: only the controller writes to the metadata log, so a broker that
/// is asked for the deletion hands it on, as it hands on a topic's creation (<see cref="CreateTopicPayload"/>). The
/// answer is the generic status frame.
/// </summary>
/// <param name="Topic">The name of the topic.</param>
/// <param name="TopicId">The id of the topic meant: one created since under the same name is not deleted.</param>
public readonly record struct DeleteTopicPayload(string Topic, Guid TopicId) : ISerializablePayload<DeleteTopicPayload>
{
    /// <inheritdoc/>
    public static DeleteTopicPayload Read(ref SurgewavePayloadReader reader)
        => new(reader.ReadString() ?? string.Empty, Guid.Parse(reader.ReadString() ?? string.Empty));

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteString(TopicId.ToString("D"));
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Topic);
        writer.WriteString(TopicId.ToString("D"));
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + System.Text.Encoding.UTF8.GetByteCount(Topic) + 2 + 36;
}
