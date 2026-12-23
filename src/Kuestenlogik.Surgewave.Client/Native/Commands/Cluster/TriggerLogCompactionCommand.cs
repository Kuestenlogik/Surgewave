using Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Cluster;

/// <summary>
/// Command to trigger log compaction.
/// </summary>
/// <param name="topics">The topics to compact; every one with the policy if null or empty.</param>
public sealed class TriggerLogCompactionCommand(IReadOnlyCollection<string>? topics = null) : ISurgewaveCommand<CompactionResultInfo>
{
    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.TriggerLogCompaction;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(topics?.Count ?? 0);
        foreach (var topic in topics ?? [])
            writer.WriteString(topic);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize()
        => sizeof(int) + (topics?.Sum(topic => sizeof(short) + System.Text.Encoding.UTF8.GetByteCount(topic)) ?? 0);

    /// <inheritdoc/>
    public CompactionResultInfo ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var wirePayload = CompactionResultPayload.Read(ref reader);
        return new CompactionResultInfo(
            wirePayload.Success,
            wirePayload.RecordsRemoved,
            wirePayload.BytesRemoved,
            wirePayload.SegmentsCompacted);
    }
}
