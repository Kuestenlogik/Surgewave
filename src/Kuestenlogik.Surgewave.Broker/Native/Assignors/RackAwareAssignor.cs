namespace Kuestenlogik.Surgewave.Broker.Native.Assignors;

/// <summary>
/// Balances the partitions as <see cref="StickyAssignor"/> does and, among assignments as balanced, takes one in
/// which members read from a leader in their own rack (#132).
/// </summary>
/// <remarks>
/// <para>
/// A consumer reads from the partition's leader. In a cluster that spans availability zones, a consumer in another
/// zone than the leader costs latency and, in most clouds, money for every record. Balance goes first: a rack with
/// fewer members than its share of leaders does not get more partitions per member for it.
/// </para>
/// <para>
/// The leader is the partition's preferred one, its first replica, and not the one of the moment. A broker that
/// restarts gives its partitions away and takes them back; following that would rebalance the group twice.
/// </para>
/// </remarks>
public sealed class RackAwareAssignor : IPartitionAssignor
{
    /// <inheritdoc />
    public string Name => "rack-aware";

    /// <summary>Assigns without knowing the partitions' racks: as <see cref="StickyAssignor"/> does.</summary>
    public Dictionary<string, List<AssignedPartition>> Assign(
        List<string> topics,
        Dictionary<string, int> topicPartitionCounts,
        List<MemberSubscription> members)
        => BalancedStickyAssignment.Assign(topics, topicPartitionCounts, members);

    /// <param name="topics">The topics to assign.</param>
    /// <param name="topicPartitionCounts">How many partitions each has.</param>
    /// <param name="members">The members and their racks.</param>
    /// <param name="racksOf">The racks of a partition's replicas, the preferred leader's first; null for a broker without.</param>
    public Dictionary<string, List<AssignedPartition>> Assign(
        List<string> topics,
        Dictionary<string, int> topicPartitionCounts,
        List<MemberSubscription> members,
        Func<AssignedPartition, IReadOnlyList<string?>> racksOf)
        => BalancedStickyAssignment.Assign(topics, topicPartitionCounts, members, racksOf);
}
