using System.Text;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.ConsumerGroups;

/// <summary>
/// Command to fetch the committed offset for a consumer group.
/// </summary>
public sealed class FetchOffsetCommand : ISurgewaveCommand<long>
{
    private readonly string _groupId;
    private readonly string _topic;
    private readonly int _partition;
    private readonly bool _requireStable;

    /// <summary>
    /// Creates the command that reads the committed offset of one partition. A stable offset is not part of an open
    /// transaction.
    /// </summary>
    public FetchOffsetCommand(string groupId, string topic, int partition, bool requireStable = false)
    {
        _groupId = groupId;
        _topic = topic;
        _partition = partition;
        _requireStable = requireStable;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.FetchOffset;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_groupId);
        writer.WriteString(_topic);
        writer.WriteInt32(_partition);
        if (_requireStable)
            writer.WriteUInt8(1);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() =>
        2 + Encoding.UTF8.GetByteCount(_groupId ?? "") +
        2 + Encoding.UTF8.GetByteCount(_topic ?? "") +
        4 + 1;

    /// <inheritdoc/>
    public long ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        var errorCode = reader.ReadUInt16();
        if (errorCode != 0)
            throw new InvalidOperationException($"FetchOffset failed with error code: {errorCode}");

        return reader.ReadInt64();
    }
}
