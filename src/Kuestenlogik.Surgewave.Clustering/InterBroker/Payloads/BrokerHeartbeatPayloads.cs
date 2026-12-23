using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

// #60 Inc2 — native SRWV payloads for the inter-broker BrokerHeartbeat RPC
// (opcode SurgewaveOpCode.InterBrokerHeartbeat). Definitions + serialization only; wired into the
// native inter-broker server (Inc4) and the native lifecycle client (Inc6) later. Native frames
// only ever travel between native-capable peers (old peers get the Kafka-wire fallback), so this
// format need NOT match the Kafka wire — it only has to round-trip with itself.

/// <summary>Native wire form of <see cref="BrokerHeartbeatInput"/>.</summary>
public readonly record struct BrokerHeartbeatRequestPayload(BrokerHeartbeatInput Input)
    : ISerializablePayload<BrokerHeartbeatRequestPayload>
{
    /// <inheritdoc/>
    public static BrokerHeartbeatRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        var brokerId = reader.ReadInt32();
        var brokerEpoch = reader.ReadInt64();
        var currentMetadataOffset = reader.ReadInt64();
        var wantFence = reader.ReadBoolean();
        var wantShutDown = reader.ReadBoolean();

        // The offline log directories (#162), each as the 16 bytes of its id, length-prefixed like the registration's
        // incarnation id.
        var offlineCount = reader.ReadInt32();
        var offlineLogDirs = new List<Guid>(offlineCount);
        for (var i = 0; i < offlineCount; i++)
            offlineLogDirs.Add(new Guid(reader.ReadBytes()));

        return new(new BrokerHeartbeatInput(
            brokerId, brokerEpoch, currentMetadataOffset, wantFence, wantShutDown, offlineLogDirs));
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Input.BrokerId);
        writer.WriteInt64(Input.BrokerEpoch);
        writer.WriteInt64(Input.CurrentMetadataOffset);
        writer.WriteBoolean(Input.WantFence);
        writer.WriteBoolean(Input.WantShutDown);
        writer.WriteInt32(Input.OfflineLogDirs.Count);
        foreach (var dir in Input.OfflineLogDirs)
            writer.WriteBytes(dir.ToByteArray());
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Input.BrokerId);
        writer.WriteInt64(Input.BrokerEpoch);
        writer.WriteInt64(Input.CurrentMetadataOffset);
        writer.WriteBoolean(Input.WantFence);
        writer.WriteBoolean(Input.WantShutDown);
        writer.WriteInt32(Input.OfflineLogDirs.Count);
        foreach (var dir in Input.OfflineLogDirs)
            writer.WriteBytes(dir.ToByteArray());
    }

    /// <inheritdoc/>
    public int EstimateSize() => 4 + 8 + 8 + 1 + 1 + 4 + Input.OfflineLogDirs.Count * (4 + 16);
}

/// <summary>Native wire form of <see cref="BrokerHeartbeatOutcome"/>.</summary>
public readonly record struct BrokerHeartbeatResponsePayload(BrokerHeartbeatOutcome Outcome)
    : ISerializablePayload<BrokerHeartbeatResponsePayload>
{
    /// <inheritdoc/>
    public static BrokerHeartbeatResponsePayload Read(ref SurgewavePayloadReader reader)
        => new(new BrokerHeartbeatOutcome(
            Status: (ClusterRpcStatus)reader.ReadInt16(),
            IsFenced: reader.ReadBoolean(),
            IsCaughtUp: reader.ReadBoolean(),
            ShouldShutDown: reader.ReadBoolean()));

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt16((short)Outcome.Status);
        writer.WriteBoolean(Outcome.IsFenced);
        writer.WriteBoolean(Outcome.IsCaughtUp);
        writer.WriteBoolean(Outcome.ShouldShutDown);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt16((short)Outcome.Status);
        writer.WriteBoolean(Outcome.IsFenced);
        writer.WriteBoolean(Outcome.IsCaughtUp);
        writer.WriteBoolean(Outcome.ShouldShutDown);
    }

    /// <inheritdoc/>
    public int EstimateSize() => 2 + 1 + 1 + 1;
}
