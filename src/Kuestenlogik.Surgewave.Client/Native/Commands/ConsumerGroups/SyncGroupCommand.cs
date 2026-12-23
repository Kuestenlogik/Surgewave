using Kuestenlogik.Surgewave.Client.Native.Operations.ConsumerGroups;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.ConsumerGroups;

/// <summary>
/// Command to sync a consumer group (called by leader to distribute assignments).
/// </summary>
public sealed class SyncGroupCommand : ISurgewaveCommand<SyncGroupResponse>
{
    private readonly SyncGroupRequestPayload _request;

    /// <summary>Creates the command that hands in the assignments of a leader and asks for the member's own.</summary>
    public SyncGroupCommand(
        string groupId,
        string memberId,
        int generationId,
        List<(string MemberId, byte[] Assignment)> assignments)
    {
        var assignmentPayloads = new MemberAssignmentPayload[assignments.Count];
        for (int i = 0; i < assignments.Count; i++)
        {
            assignmentPayloads[i] = new MemberAssignmentPayload
            {
                MemberId = assignments[i].MemberId,
                Assignment = assignments[i].Assignment
            };
        }

        _request = new SyncGroupRequestPayload
        {
            GroupId = groupId,
            MemberId = memberId,
            GenerationId = generationId,
            Assignments = assignmentPayloads
        };
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.SyncGroup;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) => _request.Write(ref writer);

    /// <inheritdoc/>
    public int EstimateRequestSize() => _request.EstimateSize();

    /// <inheritdoc/>
    public SyncGroupResponse ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var response = SyncGroupResponsePayload.Read(ref reader);
        return new SyncGroupResponse(response.ErrorCode, response.Assignment);
    }
}
