namespace Kuestenlogik.Surgewave.Streams.Runtime;

/// <summary>
/// Shares the partitions of an application's topics out to its instances. A task reads the partitions of one number,
/// of every topic it joins, so these stay together; and because an instance keeps the state of its tasks to itself, a
/// task stays where it is as long as no instance has more than its share.
/// </summary>
internal sealed class StreamsAssignor
{
    // The last distribution, for as long as this instance leads the group.
    private Dictionary<int, string> _owners = [];

    public Dictionary<string, List<(string Topic, int Partition)>> Assign(
        IReadOnlyList<(string MemberId, IReadOnlyCollection<string> Topics)> subscriptions,
        IReadOnlyDictionary<string, int> partitionCounts)
    {
        var members = subscriptions.Select(s => s.MemberId).Order(StringComparer.Ordinal).ToList();
        var tasks = partitionCounts.Values.DefaultIfEmpty().Max();
        var share = (tasks + members.Count - 1) / members.Count;
        var load = members.ToDictionary(m => m, _ => 0);

        // How many instances may have a task more than the others.
        var larger = tasks - (share - 1) * members.Count;

        var owners = new Dictionary<int, string>();
        for (var task = 0; task < tasks; task++)
        {
            if (_owners.TryGetValue(task, out var owner) && load.TryGetValue(owner, out var count)
                && (count < share - 1 || (count == share - 1 && larger-- > 0)))
            {
                owners[task] = owner;
                load[owner]++;
            }
        }

        for (var task = 0; task < tasks; task++)
        {
            if (owners.ContainsKey(task))
                continue;
            var least = members.MinBy(m => load[m])!;
            owners[task] = least;
            load[least]++;
        }

        _owners = owners;

        var assignment = members.ToDictionary(m => m, _ => new List<(string, int)>());
        foreach (var (topic, partitions) in partitionCounts)
        {
            for (var partition = 0; partition < partitions; partition++)
                assignment[owners[partition]].Add((topic, partition));
        }
        return assignment;
    }
}
