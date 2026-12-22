using System.Buffers.Binary;
using System.Text;

namespace Kuestenlogik.Surgewave.Broker.Native.Assignors;

/// <summary>
/// The assignment the sticky and the rack-aware assignors share: as balanced as the subscriptions allow, then, where
/// racks are given, as many partitions as possible with a member in the rack they are read from, and of the rest it
/// keeps what the members had.
/// </summary>
/// <remarks>
/// <para>
/// Where every member subscribes to the same topics, no two members differ by more than one partition, and no
/// assignment as balanced has more partitions in the rack of their leader: members of a rack stand in for each other,
/// so filling them one partition after the other wastes no place. Computed again from its own result it moves nothing.
/// </para>
/// <para>
/// Where the subscriptions differ, a member can be out of reach of a partition, and the balance is found by moving
/// partitions to members with fewer. The racks then only decide between members that are equally loaded.
/// </para>
/// </remarks>
internal static class BalancedStickyAssignment
{
    // How near a member is to a partition.
    private const int InTheLeadersRack = 0;
    private const int InAReplicasRack = 1;
    private const int Elsewhere = 2;

    /// <param name="topics">The topics to assign.</param>
    /// <param name="topicPartitionCounts">How many partitions each has; a topic without is passed over.</param>
    /// <param name="members">The members, with their previous assignment as user data.</param>
    /// <param name="racksOf">
    /// The racks of a partition's replicas, the one it is read from first. Null assigns without regard to racks.
    /// </param>
    public static Dictionary<string, List<AssignedPartition>> Assign(
        List<string> topics,
        Dictionary<string, int> topicPartitionCounts,
        List<MemberSubscription> members,
        Func<AssignedPartition, IReadOnlyList<string?>>? racksOf = null)
    {
        var result = members.ToDictionary(m => m.MemberId, _ => new List<AssignedPartition>(), StringComparer.Ordinal);
        if (members.Count == 0)
            return result;

        var work = new Work(topics, topicPartitionCounts, members, racksOf);
        work.Run();
        work.CopyTo(result);
        return result;
    }

    private sealed class Work
    {
        private readonly MemberSubscription[] _members;
        private readonly List<AssignedPartition> _partitions = [];
        private readonly List<int[]> _subscribers = [];
        private readonly List<IReadOnlyList<string?>?> _racks = [];
        private readonly int[] _owner;
        private readonly int[] _previousOwner;
        private readonly int[] _count;
        private readonly bool _sameSubscriptions;
        private readonly int _share;
        private int _largerShares;

        // How many of a rack's members need the larger share for the partitions led in that rack.
        private readonly Dictionary<string, int> _largerSharesOfRack = new(StringComparer.Ordinal);

        public Work(
            List<string> topics,
            Dictionary<string, int> topicPartitionCounts,
            List<MemberSubscription> members,
            Func<AssignedPartition, IReadOnlyList<string?>>? racksOf)
        {
            _members = [.. members.OrderBy(m => m.MemberId, StringComparer.Ordinal)];
            _count = new int[_members.Length];
            _sameSubscriptions = true;

            var subscribed = _members.Select(m => m.Topics.ToHashSet(StringComparer.Ordinal)).ToArray();
            var index = new Dictionary<AssignedPartition, int>();
            foreach (var topic in topics.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
            {
                var subscribers = Enumerable.Range(0, _members.Length).Where(m => subscribed[m].Contains(topic)).ToArray();
                if (subscribers.Length == 0 || !topicPartitionCounts.TryGetValue(topic, out var count))
                    continue;

                _sameSubscriptions &= subscribers.Length == _members.Length;
                for (var p = 0; p < count; p++)
                {
                    var partition = new AssignedPartition(topic, p);
                    index[partition] = _partitions.Count;
                    _partitions.Add(partition);
                    _subscribers.Add(subscribers);
                    _racks.Add(racksOf?.Invoke(partition));
                }
            }

            _owner = new int[_partitions.Count];
            _previousOwner = new int[_partitions.Count];
            Array.Fill(_owner, -1);
            Array.Fill(_previousOwner, -1);
            for (var m = 0; m < _members.Length; m++)
            {
                foreach (var partition in ReadPrevious(_members[m].UserData))
                {
                    if (index.TryGetValue(partition, out var p) && _previousOwner[p] < 0 && subscribed[m].Contains(partition.Topic))
                        _previousOwner[p] = m;
                }
            }

            (_share, _largerShares) = _sameSubscriptions
                ? Math.DivRem(_partitions.Count, _members.Length)
                : (int.MaxValue, 0);
            if (_sameSubscriptions)
                CountLargerSharesOfRacks();
        }

        private void CountLargerSharesOfRacks()
        {
            var ledIn = _racks.Where(r => r is { Count: > 0 } && r[0] is not null).CountBy(r => r![0]!).ToDictionary(StringComparer.Ordinal);
            foreach (var (rack, members) in _members.Where(m => m.Rack is { Length: > 0 }).CountBy(m => m.Rack!))
                _largerSharesOfRack[rack] = Math.Clamp(ledIn.GetValueOrDefault(rack) - (_share * members), 0, members);
        }

        public void Run()
        {
            // The rack comes before the previous owner: a partition moves to a member in its leader's rack that has
            // room for it. A member in the rack of another replica reads from the leader all the same, and is taken
            // only for a partition that has to move.
            Keep(InTheLeadersRack);
            if (_sameSubscriptions)
                Place(InTheLeadersRack);
            Keep(Elsewhere);
            if (_sameSubscriptions)
                Place(InAReplicasRack);
            Place(Elsewhere);

            if (!_sameSubscriptions)
                Balance();
        }

        public void CopyTo(Dictionary<string, List<AssignedPartition>> result)
        {
            // By topic and partition, which is the order they are in.
            for (var p = 0; p < _partitions.Count; p++)
            {
                if (_owner[p] >= 0)
                    result[_members[_owner[p]].MemberId].Add(_partitions[p]);
            }
        }

        private void Keep(int atMost)
        {
            for (var p = 0; p < _partitions.Count; p++)
            {
                if (_owner[p] < 0 && _previousOwner[p] is >= 0 and var m && HasRoom(m) && Distance(p, m) <= atMost
                    && (atMost != InTheLeadersRack || MayKeepItsLarger(m)))
                    Give(p, m);
            }
        }

        // A member keeps a larger share for its rack's sake only where the rack needs it. Taken by a member whose
        // neighbours have room, it would be missing in a rack that leads more partitions than its members hold.
        private bool MayKeepItsLarger(int member)
        {
            if (_count[member] < _share)
                return true;

            var rack = _members[member].Rack!;
            if (_largerSharesOfRack.GetValueOrDefault(rack) == 0)
                return false;

            _largerSharesOfRack[rack]--;
            return true;
        }

        private void Place(int atMost)
        {
            for (var p = 0; p < _partitions.Count; p++)
            {
                if (_owner[p] >= 0 || (atMost < Elsewhere && _racks[p] is null))
                    continue;

                var best = -1;
                foreach (var m in _subscribers[p])
                {
                    if (HasRoom(m) && Distance(p, m) <= atMost && (best < 0 || IsBetter(p, m, best)))
                        best = m;
                }

                if (best >= 0)
                    Give(p, best);
            }
        }

        // Every move evens two members out, or keeps them as uneven and brings the partition into its leader's rack.
        private void Balance()
        {
            bool moved;
            do
            {
                moved = false;
                for (var p = _partitions.Count - 1; p >= 0; p--)
                {
                    var from = _owner[p];
                    var to = from;
                    foreach (var m in _subscribers[p])
                    {
                        var better = _count[m] + 1 < _count[from]
                            || (_count[m] + 1 == _count[from] && Distance(p, m) == InTheLeadersRack && Distance(p, from) != InTheLeadersRack);
                        if (m != from && better && (to == from || IsBetter(p, m, to)))
                            to = m;
                    }

                    if (to == from)
                        continue;

                    _count[from]--;
                    Give(p, to);
                    moved = true;
                }
            }
            while (moved);
        }

        private bool IsBetter(int partition, int member, int than)
            => _count[member] != _count[than]
                ? _count[member] < _count[than]
                : Distance(partition, member) < Distance(partition, than);

        // With the same subscriptions, some members have one partition more than the others where it does not come out
        // even; how many is what is left of the larger shares.
        private bool HasRoom(int member)
            => _count[member] < _share || (_count[member] == _share && _largerShares > 0);

        private void Give(int partition, int member)
        {
            if (_count[member] == _share)
                _largerShares--;
            _count[member]++;
            _owner[partition] = member;
        }

        private int Distance(int partition, int member)
        {
            if (_racks[partition] is not { Count: > 0 } racks || _members[member].Rack is not { Length: > 0 } rack)
                return Elsewhere;
            if (string.Equals(racks[0], rack, StringComparison.Ordinal))
                return InTheLeadersRack;
            for (var i = 1; i < racks.Count; i++)
            {
                if (string.Equals(racks[i], rack, StringComparison.Ordinal))
                    return InAReplicasRack;
            }

            return Elsewhere;
        }
    }

    // [topicCount(2)] then per topic [length(2)][name][partitionCount(4)][partition(4)…]. A client's own user data can
    // be anything; what does not read as this is no previous assignment.
    private static List<AssignedPartition> ReadPrevious(byte[] userData)
    {
        var partitions = new List<AssignedPartition>();
        try
        {
            var rest = userData.AsSpan();
            if (rest.Length < 2)
                return partitions;

            var topicCount = BinaryPrimitives.ReadInt16BigEndian(rest);
            rest = rest[2..];
            for (var t = 0; t < topicCount && !rest.IsEmpty; t++)
            {
                var length = BinaryPrimitives.ReadInt16BigEndian(rest);
                var topic = Encoding.UTF8.GetString(rest.Slice(2, length));
                rest = rest[(2 + length)..];

                var count = BinaryPrimitives.ReadInt32BigEndian(rest);
                rest = rest[4..];
                for (var p = 0; p < count && rest.Length >= 4; p++)
                {
                    partitions.Add(new AssignedPartition(topic, BinaryPrimitives.ReadInt32BigEndian(rest)));
                    rest = rest[4..];
                }
            }

            return partitions;
        }
        catch (ArgumentOutOfRangeException)
        {
            return [];
        }
    }
}
