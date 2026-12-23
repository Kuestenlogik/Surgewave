using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Topics;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Topics;

/// <summary>
/// Command to add partitions to an existing topic.
/// </summary>
public sealed class CreatePartitionsCommand : VoidCommand
{
    private readonly CreatePartitionsRequestPayload _payload;

    /// <summary>Creates the command that raises the partition count of the topic to the given number.</summary>
    public CreatePartitionsCommand(string topicName, int totalPartitions)
    {
        _payload = new CreatePartitionsRequestPayload
        {
            TopicName = topicName,
            TotalPartitions = totalPartitions
        };
    }

    /// <inheritdoc/>
    public override SurgewaveOpCode OpCode => SurgewaveOpCode.CreatePartitions;

    /// <inheritdoc/>
    public override void WriteRequest(ref SurgewavePayloadWriter writer) => _payload.Write(ref writer);

    /// <inheritdoc/>
    public override int EstimateRequestSize() => _payload.EstimateSize();
}
