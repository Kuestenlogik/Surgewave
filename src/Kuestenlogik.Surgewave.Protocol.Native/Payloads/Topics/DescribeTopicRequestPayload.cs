namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Topics;

/// <summary>
/// Wire format for DescribeTopic request.
/// </summary>
public readonly record struct DescribeTopicRequestPayload
{
    /// <summary>Name of the topic.</summary>
    public string TopicName { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static DescribeTopicRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new DescribeTopicRequestPayload
        {
            TopicName = reader.ReadString() ?? string.Empty
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TopicName);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TopicName);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(TopicName ?? "");
}
