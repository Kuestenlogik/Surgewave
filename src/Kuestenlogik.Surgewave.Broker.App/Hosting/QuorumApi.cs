using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;

namespace Kuestenlogik.Surgewave.Broker.Hosting;

/// <summary>
/// What the gRPC cluster service asks of the cluster for the quorum of the metadata log (#343): the leader's
/// description of it, and a change of its voters, each in the service's own types.
/// </summary>
internal static class QuorumApi
{
    // The name Kafka's tools and the broker's registration give the endpoint the metadata log is replicated over.
    private const string ReplicationListener = "REPLICATION";

    /// <summary>The quorum as the leader knows it, null where no leader answered.</summary>
    public static async Task<QuorumDto?> DescribeAsync(IQuorumDescriber quorum, ClusterState cluster, CancellationToken ct)
    {
        var description = await quorum.DescribeQuorumAsync(ct).ConfigureAwait(false);
        if (description is null)
            return null;

        // The directory ids and endpoints are those of the voter set in this broker's log, which a broker that
        // does not lead holds as the leader does once it has caught up; a node the voter set names no directory
        // for has the one its broker registered with (#347).
        var voters = quorum.VotersOfLog;
        var named = voters?.Voters.ToDictionary(v => v.NodeId) ?? [];

        QuorumReplicaDto Replica(QuorumReplica replica) => new(
            replica.NodeId,
            VoterDirectories.Of(voters, cluster, replica.NodeId),
            replica.LogEndOffset,
            replica.LastFetchTimestamp,
            replica.LastCaughtUpTimestamp,
            named.TryGetValue(replica.NodeId, out var voter)
                ? [.. voter.Listeners.Select(l => new RaftListenerDto(l.Name, l.Host, l.Port))]
                : []);

        return new QuorumDto(
            description.LeaderId,
            description.LeaderEpoch,
            description.HighWatermark,
            [.. description.Voters.Select(Replica)],
            [.. description.Observers.Select(r => Replica(r) with { Listeners = [] })]);
    }

    /// <summary>Has the leader make <paramref name="change"/>, and says how it ended.</summary>
    public static async Task<VoterChangeResultDto> ChangeAsync(
        IQuorumDescriber quorum, ClusterState cluster, VoterChangeDto change, CancellationToken ct)
    {
        IReadOnlyList<RaftListener> listeners =
            [.. change.Listeners.Select(l => new RaftListener { Name = l.Name, Host = l.Host, Port = (ushort)l.Port })];

        // A node to add is a broker of the cluster, which follows the log already: where the request names no
        // endpoint it is the one the cluster replicates to it over.
        if (change.Add && listeners.Count == 0)
        {
            if (!cluster.Brokers.TryGetValue(change.NodeId, out var broker))
            {
                return new VoterChangeResultDto(
                    VoterChangeStatus.Invalid,
                    $"Node {change.NodeId} is no broker of the cluster, and the request names no endpoint for it.", -1, -1);
            }

            listeners = [new RaftListener { Name = ReplicationListener, Host = broker.Host, Port = (ushort)broker.ReplicationPort }];
        }

        var result = await quorum.ChangeVoterAsync(
            new VoterChange(
                change.Add ? VoterChangeKind.Add : VoterChangeKind.Remove,
                change.NodeId,
                change.DirectoryId,
                listeners,
                change.Timeout,
                change.AwaitCommit),
            ct).ConfigureAwait(false);

        return new VoterChangeResultDto(
            result.Outcome switch
            {
                VoterChangeOutcome.Done => VoterChangeStatus.Done,
                VoterChangeOutcome.NotLeader => VoterChangeStatus.NotLeader,
                VoterChangeOutcome.TimedOut => VoterChangeStatus.TimedOut,
                VoterChangeOutcome.DuplicateVoter => VoterChangeStatus.DuplicateVoter,
                VoterChangeOutcome.VoterNotFound => VoterChangeStatus.VoterNotFound,
                _ => VoterChangeStatus.Invalid,
            },
            result.Message,
            result.LeaderId,
            result.LeaderEpoch);
    }
}
