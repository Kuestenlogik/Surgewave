namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

/// <summary>
/// Wire format for GetGroupLag request.
/// </summary>
public readonly record struct GetGroupLagRequestPayload
{
    /// <summary>Id of the group.</summary>
    public string GroupId { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetGroupLagRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new GetGroupLagRequestPayload
        {
            GroupId = reader.ReadString() ?? ""
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(GroupId);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(GroupId);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(GroupId ?? "");
}
