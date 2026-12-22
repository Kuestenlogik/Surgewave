using Kuestenlogik.Surgewave.Clustering.Cluster;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Which brokers the replication does not get on with, inferred by the controller from the ISRs in the metadata log
/// (#238): a broker that answers its heartbeats and still serves nobody, and does not say so itself.
/// </summary>
/// <remarks>
/// <para>
/// A leader takes a follower out of the ISR when the follower has not caught up with it within the replica lag time.
/// That happens only where there is something to catch up with: a follower of a quiet partition has everything and
/// stays in. So an ISR a live replica is missing from says that there was traffic and no progress on it, and who is
/// to blame is in how the two get on with others:
/// </para>
/// <list type="bullet">
/// <item>a <b>follower</b> is stalled when it is in sync with none of its leaders, one of which others keep up with;</item>
/// <item>a <b>leader</b> is stalled when none of its followers is in sync with it, one of which keeps up with another
/// leader.</item>
/// </list>
/// <para>
/// Two brokers that get on with nobody but each other, and not with each other, are no evidence against either. Nor is
/// a state that has only just begun: a broker that has restarted is in sync with nobody until it has caught up. It is
/// held to be stalled once the state has lasted for the time given, and no longer than the state lasts.
/// </para>
/// <para>Not thread-safe but for <see cref="IsStalled"/>: one caller looks.</para>
/// </remarks>
internal sealed class ReplicationProgress(ClusterState state, Func<int, bool> isUp, TimeSpan patience, TimeProvider time)
{
    private readonly Dictionary<int, long> _since = [];
    private volatile HashSet<int> _stalled = [];

    /// <summary>Whether <paramref name="brokerId"/> was stalled at the last look.</summary>
    public bool IsStalled(int brokerId) => _stalled.Contains(brokerId);

    /// <summary>Looks at the ISRs as they are now, and returns who is stalled since the last look and who no longer is.</summary>
    public (IReadOnlyList<int> Stalled, IReadOnlyList<int> Recovered) Look()
    {
        var suspects = Suspects();
        foreach (var brokerId in _since.Keys.Except(suspects).ToList())
            _since.Remove(brokerId);

        var now = time.GetTimestamp();
        foreach (var brokerId in suspects)
            _since.TryAdd(brokerId, now);

        var before = _stalled;
        var stalled = _since.Where(s => time.GetElapsedTime(s.Value, now) >= patience).Select(s => s.Key).ToHashSet();
        _stalled = stalled;
        return ([.. stalled.Except(before).Order()], [.. before.Except(stalled).Order()]);
    }

    private HashSet<int> Suspects()
    {
        // Leaders somebody keeps up with, followers that keep up with somebody, and the pairs that do not get on.
        var serves = new HashSet<int>();
        var follows = new HashSet<int>();
        var behind = new HashSet<(int Leader, int Follower)>();

        foreach (var (tp, partition) in state.PartitionStates)
        {
            var leader = partition.LeaderBrokerId;
            if (leader < 0 || !isUp(leader))
                continue;

            var isr = state.GetIsrSnapshot(tp);
            foreach (var replica in partition.Replicas)
            {
                if (replica == leader || !isUp(replica))
                    continue;

                if (isr.Contains(replica))
                {
                    serves.Add(leader);
                    follows.Add(replica);
                }
                else
                {
                    behind.Add((leader, replica));
                }
            }
        }

        var suspects = new HashSet<int>();
        foreach (var (leader, follower) in behind)
        {
            if (serves.Contains(leader) && !follows.Contains(follower))
                suspects.Add(follower);
            if (!serves.Contains(leader) && follows.Contains(follower))
                suspects.Add(leader);
        }

        return suspects;
    }
}
