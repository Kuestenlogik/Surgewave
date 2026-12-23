using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.ConsumerGroups;

/// <summary>
/// Command to delete a consumer group.
/// </summary>
public sealed class DeleteGroupCommand : ISurgewaveVoidCommand
{
    private readonly DeleteGroupRequestPayload _request;

    /// <summary>Creates the command for the given group.</summary>
    public DeleteGroupCommand(string groupId)
    {
        _request = new DeleteGroupRequestPayload { GroupId = groupId };
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DeleteGroup;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) => _request.Write(ref writer);

    /// <inheritdoc/>
    public int EstimateRequestSize() => _request.EstimateSize();

    /// <inheritdoc/>
    public Unit ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        ValidateResponse(ref reader, header);
        return Unit.Value;
    }

    /// <inheritdoc/>
    public void ValidateResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var response = DeleteGroupResponsePayload.Read(ref reader);
        if (response.ErrorCode != 0)
            throw new InvalidOperationException($"DeleteGroup failed with error code: {response.ErrorCode}");
    }
}
