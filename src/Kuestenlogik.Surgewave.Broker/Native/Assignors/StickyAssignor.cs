namespace Kuestenlogik.Surgewave.Broker.Native.Assignors;

/// <summary>
/// Balances the partitions over the members and moves as few of them as that takes.
/// </summary>
/// <remarks>
/// It used to keep every previous assignment, whatever the balance: a member that joined a group whose partitions
/// were all assigned got none (#132).
/// </remarks>
/// <param name="name">
/// The name it is asked for by. Kafka's broker calls its assignor of this kind <c>uniform</c>.
/// </param>
public sealed class StickyAssignor(string name = "sticky") : IPartitionAssignor
{
    /// <inheritdoc />
    public string Name => name;

    /// <inheritdoc />
    public Dictionary<string, List<AssignedPartition>> Assign(
        List<string> topics,
        Dictionary<string, int> topicPartitionCounts,
        List<MemberSubscription> members)
        => BalancedStickyAssignment.Assign(topics, topicPartitionCounts, members);
}
