using Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Cluster;

/// <summary>
/// Command to execute a partition reassignment plan.
/// </summary>
public sealed class AlterPartitionReassignmentsCommand : ISurgewaveCommand<ReassignmentResult>
{
    private readonly AlterReassignmentsRequestPayload _request;

    /// <summary>Creates the command for the given reassignments.</summary>
    public AlterPartitionReassignmentsCommand(List<PartitionReassignmentRequest> reassignments)
    {
        var wireReassignments = reassignments.Select(r => new PartitionReassignmentRequestPayload
        {
            Topic = r.Topic,
            Partition = r.Partition,
            Replicas = r.Replicas
        }).ToArray();

        _request = new AlterReassignmentsRequestPayload { Reassignments = wireReassignments };
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.AlterPartitionReassignments;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) => _request.Write(ref writer);

    /// <inheritdoc/>
    public int EstimateRequestSize() => _request.EstimateSize();

    /// <inheritdoc/>
    public ReassignmentResult ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var wireResponse = AlterReassignmentsResponsePayload.Read(ref reader);
        return new ReassignmentResult(wireResponse.Success, wireResponse.PartitionCount, header.ErrorCode);
    }
}
