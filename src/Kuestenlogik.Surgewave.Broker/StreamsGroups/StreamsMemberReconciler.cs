namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>
/// Takes a member a step towards the target assignment (KIP-1071): it gives up what goes to others first, and gets what
/// others have only once they gave it up, so no task is run by two members at once. The steps are those of Kafka's
/// CurrentAssignmentBuilder, for active and standby tasks.
/// </summary>
internal static class StreamsMemberReconciler
{
    /// <param name="group">The group the member is in, with the target assignment of its members.</param>
    /// <param name="member">The member; its assignment, its epoch and its state are moved on.</param>
    /// <param name="owned">The tasks the member says it has, null when it does not say.</param>
    public static void Step(StreamsGroupState group, StreamsGroupMember member, (HashSet<StreamsTask> Active, HashSet<StreamsTask> Standby)? owned)
    {
        switch (member.State)
        {
            case StreamsMemberState.Stable when member.MemberEpoch == group.AssignmentEpoch:
                return;
            case StreamsMemberState.UnrevokedTasks:
                if (StillHas(member.ActivePendingRevocation.Keys, member.StandbyPendingRevocation, owned))
                    return;
                Next(group, member, member.MemberEpoch + 1, owned);
                return;
            default:
                Next(group, member, member.MemberEpoch, owned);
                return;
        }
    }

    private static void Next(
        StreamsGroupState group, StreamsGroupMember member, int epoch, (HashSet<StreamsTask> Active, HashSet<StreamsTask> Standby)? owned)
    {
        var others = group.Members.Values.Where(m => m != member).ToList();
        var here = others.Where(m => m.ProcessId.Length > 0 && string.Equals(m.ProcessId, member.ProcessId, StringComparison.Ordinal)).ToList();

        var active = member.Active.Where(t => member.TargetActive.Contains(t.Key)).ToDictionary();
        var revokeActive = member.Active.Where(t => !member.TargetActive.Contains(t.Key)).ToDictionary();
        var newActive = member.TargetActive.Where(t => !active.ContainsKey(t)).ToList();
        // Another member runs it, or another thread of this instance has its state open.
        var unreleased = newActive.RemoveAll(t => others.Exists(m => Runs(m, t)) || here.Exists(m => Keeps(m, t))) > 0;

        var standby = member.Standby.Where(member.TargetStandby.Contains).ToHashSet();
        // A standby task that becomes active is not given up: the member turns it into the active one.
        var revokeStandby = member.Standby.Where(t => !member.TargetStandby.Contains(t) && !member.TargetActive.Contains(t)).ToHashSet();
        var newStandby = member.TargetStandby.Where(t => !standby.Contains(t)).ToList();
        unreleased |= newStandby.RemoveAll(t => here.Exists(m => Runs(m, t) || Keeps(m, t))) > 0;

        // An active task that becomes a standby one is both at once: told together, the client keeps its state.
        foreach (var demoted in newStandby.Where(member.Active.ContainsKey).ToList())
        {
            newStandby.Remove(demoted);
            standby.Add(demoted);
        }

        var toRevoke = StillHas(revokeActive.Keys, revokeStandby, owned);

        // Until it gets the active task, the member goes on keeping its copy.
        standby.UnionWith(member.Standby.Where(t => member.TargetActive.Contains(t) && (toRevoke || !newActive.Contains(t))));

        if (toRevoke)
        {
            Set(StreamsMemberState.UnrevokedTasks, epoch);
            member.ActivePendingRevocation = revokeActive;
            member.StandbyPendingRevocation = revokeStandby;
            return;
        }

        foreach (var task in newActive)
            active[task] = group.AssignmentEpoch;
        standby.UnionWith(newStandby);
        Set(unreleased ? StreamsMemberState.UnreleasedTasks : StreamsMemberState.Stable, group.AssignmentEpoch);
        member.ActivePendingRevocation = [];
        member.StandbyPendingRevocation = [];

        void Set(StreamsMemberState state, int memberEpoch)
        {
            member.State = state;
            if (member.MemberEpoch != memberEpoch)
            {
                member.PreviousMemberEpoch = member.MemberEpoch;
                member.MemberEpoch = memberEpoch;
            }
            member.Active = active;
            member.Standby = standby;
        }
    }

    // A member that does not say what it has is taken to have it still.
    private static bool StillHas(
        IReadOnlyCollection<StreamsTask> active, HashSet<StreamsTask> standby, (HashSet<StreamsTask> Active, HashSet<StreamsTask> Standby)? owned)
        => (active.Count > 0 || standby.Count > 0)
            && (owned is not { } has || active.Any(has.Active.Contains) || standby.Overlaps(has.Standby));

    private static bool Runs(StreamsGroupMember member, StreamsTask task)
        => member.Active.ContainsKey(task) || member.ActivePendingRevocation.ContainsKey(task);

    private static bool Keeps(StreamsGroupMember member, StreamsTask task)
        => member.Standby.Contains(task) || member.StandbyPendingRevocation.Contains(task);
}
