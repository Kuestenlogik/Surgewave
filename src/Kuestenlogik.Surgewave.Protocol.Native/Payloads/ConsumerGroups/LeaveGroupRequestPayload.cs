using Kuestenlogik.Surgewave.Protocol.Native.Payloads;

namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

/// <summary>
/// Wire format for LeaveGroup request.
/// Shared between client (write) and broker (read) to ensure consistency.
/// </summary>
public readonly record struct LeaveGroupRequestPayload
{
    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; }

    /// <summary>Id of the member.</summary>
    public string MemberId { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static LeaveGroupRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new LeaveGroupRequestPayload
        {
            GroupId = reader.ReadString() ?? "",
            MemberId = reader.ReadString() ?? ""
        };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(GroupId);
        writer.WriteString(MemberId);
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(GroupId);
        writer.WriteString(MemberId);
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(GroupId ?? "") +
        2 + System.Text.Encoding.UTF8.GetByteCount(MemberId ?? "");
}
