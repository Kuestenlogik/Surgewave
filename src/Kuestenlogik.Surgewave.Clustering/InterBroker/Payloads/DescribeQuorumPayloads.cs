using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;

/// <summary>
/// A broker asking the leader of the metadata log for the quorum as it knows it (#340): only the leader knows how far
/// each replica is, as Kafka's brokers forward DescribeQuorum to the active controller. The request says nothing.
/// </summary>
public readonly record struct DescribeQuorumPayload : ISerializablePayload<DescribeQuorumPayload>
{
    /// <inheritdoc/>
    public static DescribeQuorumPayload Read(ref SurgewavePayloadReader reader) => default;

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
    }

    /// <inheritdoc/>
    public int EstimateSize() => 0;
}

/// <summary>
/// The leader's answer to a <see cref="DescribeQuorumPayload"/>: the quorum, or <see cref="ClusterRpcStatus.NotController"/>
/// from a node that does not lead.
/// </summary>
public readonly record struct DescribeQuorumResponsePayload(ClusterRpcStatus Status, QuorumDescription? Quorum)
    : ISerializablePayload<DescribeQuorumResponsePayload>
{
    /// <inheritdoc/>
    public static DescribeQuorumResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var status = (ClusterRpcStatus)reader.ReadInt16();
        if (status != ClusterRpcStatus.None)
            return new(status, null);

        var leaderId = reader.ReadInt32();
        var leaderEpoch = reader.ReadInt32();
        var highWatermark = reader.ReadInt64();
        var voters = ReadReplicas(ref reader);
        var observers = ReadReplicas(ref reader);

        // The voter set of the leader's log (#347), in the form it has in the log; empty where the log names none.
        var voterSet = reader.Remaining > 0 ? reader.ReadBytes() : default;
        return new(status, new QuorumDescription(
            leaderId, leaderEpoch, highWatermark, voters, observers,
            voterSet.IsEmpty ? null : VoterSetEntry.Decode(voterSet.ToArray())));
    }

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt16((short)Status);
        if (Status != ClusterRpcStatus.None || Quorum is not { } quorum)
            return;

        writer.WriteInt32(quorum.LeaderId);
        writer.WriteInt32(quorum.LeaderEpoch);
        writer.WriteInt64(quorum.HighWatermark);
        foreach (var replicas in new[] { quorum.Voters, quorum.Observers })
        {
            writer.WriteInt32(replicas.Count);
            foreach (var replica in replicas)
            {
                writer.WriteInt32(replica.NodeId);
                writer.WriteInt64(replica.LogEndOffset);
                writer.WriteInt64(replica.LastFetchTimestamp);
                writer.WriteInt64(replica.LastCaughtUpTimestamp);
            }
        }

        writer.WriteBytes(quorum.VoterSet is { } voterSet ? VoterSetEntry.Encode(voterSet) : []);
    }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt16((short)Status);
        if (Status != ClusterRpcStatus.None || Quorum is not { } quorum)
            return;

        writer.WriteInt32(quorum.LeaderId);
        writer.WriteInt32(quorum.LeaderEpoch);
        writer.WriteInt64(quorum.HighWatermark);
        foreach (var replicas in new[] { quorum.Voters, quorum.Observers })
        {
            writer.WriteInt32(replicas.Count);
            foreach (var replica in replicas)
            {
                writer.WriteInt32(replica.NodeId);
                writer.WriteInt64(replica.LogEndOffset);
                writer.WriteInt64(replica.LastFetchTimestamp);
                writer.WriteInt64(replica.LastCaughtUpTimestamp);
            }
        }

        writer.WriteBytes(quorum.VoterSet is { } voterSet ? VoterSetEntry.Encode(voterSet) : []);
    }

    /// <inheritdoc/>
    public int EstimateSize() =>
        Status != ClusterRpcStatus.None || Quorum is not { } quorum
            ? 2
            : 2 + 4 + 4 + 8 + 4 + 4 + ((quorum.Voters.Count + quorum.Observers.Count) * (4 + 8 + 8 + 8))
                + 4 + (quorum.VoterSet is { } voterSet ? VoterSetEntry.Encode(voterSet).Length : 0);

    private static List<QuorumReplica> ReadReplicas(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        var replicas = new List<QuorumReplica>(count);
        for (var i = 0; i < count; i++)
            replicas.Add(new QuorumReplica(reader.ReadInt32(), reader.ReadInt64(), reader.ReadInt64(), reader.ReadInt64()));
        return replicas;
    }
}
