using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Topics;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Topics;

/// <summary>
/// Command to describe topic configuration.
/// </summary>
public sealed class DescribeTopicConfigCommand : ISurgewaveCommand<Dictionary<string, string>>
{
    private readonly DescribeConfigRequestPayload _request;

    /// <summary>Creates the command for the topic of the given name.</summary>
    public DescribeTopicConfigCommand(string topicName)
    {
        _request = new DescribeConfigRequestPayload { TopicName = topicName };
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DescribeConfig;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) => _request.Write(ref writer);

    /// <inheritdoc/>
    public int EstimateRequestSize() => _request.EstimateSize();

    /// <inheritdoc/>
    public Dictionary<string, string> ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var response = DescribeConfigResponsePayload.Read(ref reader);
        return response.Configs.ToDictionary(c => c.Key, c => c.Value);
    }
}
