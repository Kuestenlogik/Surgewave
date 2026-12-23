using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Topics;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Topics;

/// <summary>
/// Command to delete records up to a specified offset.
/// </summary>
public sealed class DeleteRecordsCommand : ISurgewaveCommand<long>
{
    private readonly DeleteRecordsRequestPayload _payload;

    /// <summary>Creates the command that deletes the records of the partition before the given offset.</summary>
    public DeleteRecordsCommand(string topicName, int partition, long beforeOffset)
    {
        _payload = new DeleteRecordsRequestPayload
        {
            TopicName = topicName,
            Partition = partition,
            BeforeOffset = beforeOffset
        };
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DeleteRecords;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) => _payload.Write(ref writer);

    /// <inheritdoc/>
    public int EstimateRequestSize() => _payload.EstimateSize();

    /// <inheritdoc/>
    public long ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var response = DeleteRecordsResponsePayload.Read(ref reader);
        return response.LowWatermark;
    }
}
