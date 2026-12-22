using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    /// <summary>How this broker hands an election to the controller while it is not the controller itself (#297).</summary>
    public void SetLeaderElectionRequester(ILeaderElectionRequester requester)
        => _leaderElectionRequester = requester;

    /// <inheritdoc />
    /// <remarks>
    /// The rules are those of Kafka's ElectLeaders. The native ElectLeader answered success without asking anybody, and
    /// the Kafka one took the first in-sync replica for the preferred one and moved a leadership that needed no move.
    /// </remarks>
    public async Task<ClusterRpcStatus> ElectLeaderOnRequestAsync(TopicPartition tp, bool unclean, CancellationToken ct)
    {
        if (!_isController)
        {
            if (_leaderElectionRequester is not null)
                return await _leaderElectionRequester.RequestElectLeaderAsync(tp, unclean, ct).ConfigureAwait(false);

            LogNotController("ElectLeader");
            return ClusterRpcStatus.NotController;
        }

        if (_clusterState.GetPartitionState(tp) is not { } state)
            return ClusterRpcStatus.UnknownTopicOrPartition;

        if (unclean)
        {
            if (state.LeaderBrokerId >= 0 && IsEligibleLeader(state.LeaderBrokerId))
                return ClusterRpcStatus.ElectionNotNeeded;

            return await ElectLeaderAsync(tp, preferredLeader: null, unclean: true, ct).ConfigureAwait(false)
                ? ClusterRpcStatus.None
                : NotElected(ClusterRpcStatus.EligibleLeadersNotAvailable);
        }

        var preferred = state.Replicas.FirstOrDefault(-1);
        if (state.LeaderBrokerId == preferred)
            return ClusterRpcStatus.ElectionNotNeeded;
        // Where the preferred replica cannot lead, the leader stays; only a partition without one is given another.
        var canLead = state.Isr.Contains(preferred) && IsEligibleLeader(preferred);
        if (!canLead && state.LeaderBrokerId >= 0 && IsEligibleLeader(state.LeaderBrokerId))
            return ClusterRpcStatus.PreferredLeaderNotAvailable;

        return await ElectLeaderAsync(tp, canLead ? preferred : null, unclean: false, ct).ConfigureAwait(false)
            ? ClusterRpcStatus.None
            : NotElected(ClusterRpcStatus.PreferredLeaderNotAvailable);
    }

    // Why an election the controller began elected nobody: it may have lost the office on the way.
    private ClusterRpcStatus NotElected(ClusterRpcStatus asController)
        => _isController ? asController : ClusterRpcStatus.NotController;
}
