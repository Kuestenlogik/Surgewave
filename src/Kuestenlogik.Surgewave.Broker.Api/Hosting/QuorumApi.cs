using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Broker.Security;

namespace Kuestenlogik.Surgewave.Broker.Hosting;

/// <summary>
/// What the gRPC cluster service asks of the cluster for the quorum of the metadata log (#343): the leader's
/// description of it, and a change of its voters, each in the service's own types.
/// </summary>
internal static class QuorumApi
{
    // The name Kafka's tools and the broker's registration give the endpoint the metadata log is replicated over.
    private const string ReplicationListener = "REPLICATION";

    private static QuorumCaller CallerOf(QuorumCallerDto caller) => new(caller.User, caller.Host);

    /// <summary>
    /// The quorum as the leader knows it, for a caller that may have it described (#347); no quorum where no leader
    /// answered.
    /// </summary>
    public static async Task<QuorumDescribedDto> DescribeAsync(
        IQuorumDescriber quorum, ClusterState cluster, QuorumAccess access, QuorumCallerDto caller, CancellationToken ct)
    {
        if (!access.MayDescribe(CallerOf(caller)))
            return new QuorumDescribedDto(null, QuorumAccess.Refusal(CallerOf(caller), change: false));

        var description = await quorum.DescribeQuorumAsync(ct).ConfigureAwait(false);
        if (description is null)
            return new QuorumDescribedDto(null);

        // The directory ids and endpoints are those of the voter set in the leader's log, which comes with its
        // description; a node the voter set names no directory for has the one its broker registered with (#347).
        var voters = description.VoterSet;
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

        return new QuorumDescribedDto(new QuorumDto(
            description.LeaderId,
            description.LeaderEpoch,
            description.HighWatermark,
            [.. description.Voters.Select(Replica)],
            [.. description.Observers.Select(r => Replica(r) with { Listeners = [] })]));
    }

    /// <summary>
    /// Has the leader make <paramref name="change"/> for a caller that may ask for it, says how it ended, and records
    /// that it was asked for (#347).
    /// </summary>
    public static async Task<VoterChangeResultDto> ChangeAsync(
        IQuorumDescriber quorum, ClusterState cluster, QuorumAccess access, VoterChangeDto change, QuorumCallerDto caller,
        CancellationToken ct)
    {
        var who = CallerOf(caller);
        if (!access.MayChange(who))
        {
            var refusal = QuorumAccess.Refusal(who, change: true);
            access.RecordChange(change.Add, change.NodeId, who, nameof(VoterChangeStatus.NotAuthorized), done: false, refusal);
            return new VoterChangeResultDto(VoterChangeStatus.NotAuthorized, refusal, -1, -1);
        }

        var result = await MakeAsync(quorum, cluster, change, ct).ConfigureAwait(false);
        access.RecordChange(
            change.Add, change.NodeId, who, result.Status.ToString(), result.Status == VoterChangeStatus.Done, result.Message);
        return result;
    }

    private static async Task<VoterChangeResultDto> MakeAsync(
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
