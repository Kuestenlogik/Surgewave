namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>
/// Gives a streams group's tasks to its members (KIP-1071): evenly, and each to the member that has it where that keeps
/// the balance (KIP-947), so state is restored for as few tasks as possible. Standby tasks go to Streams instances that
/// do not have the task yet, on as many different racks or zones as the clients' tags tell apart.
/// </summary>
internal static class StreamsTaskAssignor
{
    /// <summary>The name Kafka has for its assignor of this kind.</summary>
    public const string Name = "sticky";

    /// <summary>Sets the target assignment of every member.</summary>
    /// <param name="groupMembers">The members that can run the tasks.</param>
    /// <param name="tasks">The tasks.</param>
    /// <param name="hasState">Whether a subtopology has state: only of that is there a copy to keep.</param>
    /// <param name="standbyReplicas">How many copies are kept.</param>
    /// <param name="rackTags">The client tags the copies are spread over.</param>
    public static void Assign(
        IEnumerable<StreamsGroupMember> groupMembers, IReadOnlyCollection<StreamsTask> tasks, Predicate<string> hasState,
        int standbyReplicas, IReadOnlyList<string> rackTags)
    {
        var members = groupMembers.OrderBy(m => m.MemberId, StringComparer.Ordinal).Select(m => new Load(m)).ToList();
        if (members.Count == 0)
            return;

        // By partition first: a member then keeps or gets tasks of every subtopology, not all of the one with the state.
        var ordered = tasks.OrderBy(t => t.Partition).ThenBy(t => t.Subtopology, StringComparer.Ordinal).ToList();
        AssignActive(members, ordered);
        if (standbyReplicas > 0)
            AssignStandby(members, ordered.FindAll(t => hasState(t.Subtopology)), standbyReplicas, rackTags);

        foreach (var member in members)
        {
            member.Member.TargetActive = member.Active;
            member.Member.TargetStandby = member.Standby;
        }
    }

    private static void AssignActive(List<Load> members, List<StreamsTask> tasks)
    {
        // The members with one task more than the others are those that have the most now: they keep them.
        var most = (tasks.Count + members.Count - 1) / members.Count;
        var withMost = tasks.Count % members.Count == 0 ? members.Count : tasks.Count % members.Count;
        var quota = new Dictionary<Load, int>();
        var existing = tasks.ToHashSet();
        foreach (var member in members.OrderByDescending(m => m.Member.TargetActive.Count(existing.Contains)))
            quota[member] = quota.Count < withMost ? most : most - 1;

        var open = new List<StreamsTask>();
        foreach (var task in tasks)
        {
            if (members.Find(m => m.Member.TargetActive.Contains(task)) is { } owner && owner.Active.Count < quota[owner])
                owner.Active.Add(task);
            else
                open.Add(task);
        }

        foreach (var task in open)
        {
            // A member that keeps a copy of the task's state goes on with it at once, one of the same instance nearly.
            var free = members.Where(m => m.Active.Count < quota[m]).ToList();
            var standby = members.Where(m => m.Member.Standby.Contains(task)).Select(m => m.Process).ToHashSet(StringComparer.Ordinal);
            free.OrderByDescending(m => m.Member.Standby.Contains(task))
                .ThenByDescending(m => standby.Contains(m.Process))
                .ThenBy(m => m.Active.Count)
                .First().Active.Add(task);
        }
    }

    private static void AssignStandby(List<Load> members, List<StreamsTask> tasks, int replicas, IReadOnlyList<string> rackTags)
    {
        var most = (tasks.Count * replicas + members.Count - 1) / members.Count;
        foreach (var task in tasks)
        {
            var holders = new List<Load> { members.Find(m => m.Active.Contains(task))! };
            for (var replica = 0; replica < replicas; replica++)
            {
                var candidates = members.Where(m => holders.TrueForAll(h => !string.Equals(h.Process, m.Process, StringComparison.Ordinal))).ToList();
                if (candidates.Count == 0)
                    break; // fewer instances than copies asked for
                var next = candidates
                    .OrderByDescending(m => TagsApart(m, holders, rackTags))
                    .ThenByDescending(m => m.Member.TargetStandby.Contains(task) && m.Standby.Count < most)
                    .ThenBy(m => m.Standby.Count + m.Active.Count)
                    .First();
                next.Standby.Add(task);
                holders.Add(next);
            }
        }
    }

    // How many of the tags have a value no holder of the task has: a copy there outlives what the tag stands for.
    private static int TagsApart(Load member, List<Load> holders, IReadOnlyList<string> tags) => tags.Count(tag =>
        member.Member.ClientTags.TryGetValue(tag, out var value)
        && holders.TrueForAll(h => !h.Member.ClientTags.TryGetValue(tag, out var other) || !string.Equals(other, value, StringComparison.Ordinal)));

    private sealed record Load(StreamsGroupMember Member)
    {
        // A client that names no process is taken for one of its own.
        public string Process { get; } = Member.ProcessId.Length > 0 ? Member.ProcessId : Member.MemberId;
        public HashSet<StreamsTask> Active { get; } = [];
        public HashSet<StreamsTask> Standby { get; } = [];
    }
}
