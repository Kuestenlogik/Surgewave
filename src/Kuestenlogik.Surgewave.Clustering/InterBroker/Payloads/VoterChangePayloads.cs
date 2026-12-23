using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker handing a change of the metadata log's voters to the log's leader (#341): only the leader writes the
/// voter set, as Kafka's brokers forward AddRaftVoter and RemoveRaftVoter to the active controller.
/// </summary>
public readonly record struct VoterChangePayload(VoterChange Change) : ISerializablePayload<VoterChangePayload>
{
    /// <inheritdoc/>
    public static VoterChangePayload Read(ref SurgewavePayloadReader reader)
    {
        var kind = (VoterChangeKind)reader.ReadUInt8();
        var nodeId = reader.ReadInt32();
        var directoryId = new Guid(reader.ReadBytes());
        var timeoutMs = reader.ReadInt32();
        var awaitCommit = reader.ReadBoolean();
        var count = reader.ReadInt32();
        var listeners = new List<RaftListener>(count);
        for (var i = 0; i < count; i++)
        {
            listeners.Add(new RaftListener
            {
                Name = reader.ReadString() ?? string.Empty,
                Host = reader.ReadString() ?? string.Empty,
                Port = reader.ReadUInt16(),
            });
        }

        return new(new VoterChange(kind, nodeId, directoryId, listeners, TimeSpan.FromMilliseconds(timeoutMs), awaitCommit));
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt8((byte)Change.Kind);
        writer.WriteInt32(Change.NodeId);
        writer.WriteBytes(Change.DirectoryId.ToByteArray());
        writer.WriteInt32((int)Change.Timeout.TotalMilliseconds);
        writer.WriteBoolean(Change.AwaitCommit);
        writer.WriteInt32(Change.Listeners.Count);
        foreach (var listener in Change.Listeners)
        {
            writer.WriteString(listener.Name);
            writer.WriteString(listener.Host);
            writer.WriteUInt16(listener.Port);
        }
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt8((byte)Change.Kind);
        writer.WriteInt32(Change.NodeId);
        writer.WriteBytes(Change.DirectoryId.ToByteArray());
        writer.WriteInt32((int)Change.Timeout.TotalMilliseconds);
        writer.WriteBoolean(Change.AwaitCommit);
        writer.WriteInt32(Change.Listeners.Count);
        foreach (var listener in Change.Listeners)
        {
            writer.WriteString(listener.Name);
            writer.WriteString(listener.Host);
            writer.WriteUInt16(listener.Port);
        }
    }

    /// <inheritdoc/>
    public int EstimateSize()
    {
        var size = 1 + 4 + 4 + 16 + 4 + 1 + 4;
        foreach (var listener in Change.Listeners)
            size += 2 + System.Text.Encoding.UTF8.GetByteCount(listener.Name) + 2 + System.Text.Encoding.UTF8.GetByteCount(listener.Host) + 2;
        return size;
    }
}

/// <summary>The leader's answer to a <see cref="VoterChangePayload"/>.</summary>
public readonly record struct VoterChangeResponsePayload(VoterChangeResult Result) : ISerializablePayload<VoterChangeResponsePayload>
{
    /// <inheritdoc/>
    public static VoterChangeResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var outcome = (VoterChangeOutcome)reader.ReadInt16();
        var leaderId = reader.ReadInt32();
        var leaderEpoch = reader.ReadInt32();
        var message = reader.ReadNullableString();
        return new(new VoterChangeResult(outcome, message, leaderId, leaderEpoch));
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt16((short)Result.Outcome);
        writer.WriteInt32(Result.LeaderId);
        writer.WriteInt32(Result.LeaderEpoch);
        writer.WriteNullableString(Result.Message);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt16((short)Result.Outcome);
        writer.WriteInt32(Result.LeaderId);
        writer.WriteInt32(Result.LeaderEpoch);
        writer.WriteNullableString(Result.Message);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + 4 + 4 + 1 + 2 + System.Text.Encoding.UTF8.GetByteCount(Result.Message ?? string.Empty);
}
