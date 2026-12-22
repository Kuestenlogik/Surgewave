using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Kuestenlogik.Surgewave.Coordination.Streams;

namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>
/// A topology held against the topics that are there (KIP-1071): how many partitions its internal topics need, which of
/// them are missing, and how many tasks each subtopology has. The rules are those of Kafka's InternalTopicManager.
/// </summary>
internal sealed record StreamsTopologyConfiguration
{
    /// <summary>The topology with the partitions of its internal topics decided; as it came where they cannot be.</summary>
    public required StreamsTopology Topology { get; init; }

    /// <summary>How many tasks each subtopology has; empty unless the topology is ready.</summary>
    public IReadOnlyDictionary<string, int> TaskCounts { get; init; } = new Dictionary<string, int>();

    /// <summary>The internal topics to create, with their partitions.</summary>
    public IReadOnlyList<StreamsTopicInfo> MissingInternalTopics { get; init; } = [];

    /// <summary>What stands in the way, null when the topology is ready.</summary>
    public StreamsGroupStatusInfo? Problem { get; init; }

    /// <summary>Of the topics the topology names and their partition counts; it changes when they do.</summary>
    public long Fingerprint { get; init; }

    public bool IsReady => Problem is null;

    public IEnumerable<StreamsTask> Tasks =>
        TaskCounts.SelectMany(count => Enumerable.Range(0, count.Value).Select(partition => new StreamsTask(count.Key, partition)));

    /// <exception cref="InvalidStreamsTopologyException">The topology cannot be run, whatever topics there are.</exception>
    public static StreamsTopologyConfiguration Of(StreamsTopology topology, Func<string, int?> partitionsOf)
    {
        var fingerprint = FingerprintOf(topology, partitionsOf);
        try
        {
            var missing = topology.Subtopologies.SelectMany(s => s.SourceTopics).Where(t => partitionsOf(t) is null)
                .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
            if (missing.Count > 0)
                throw new StreamsTopicsDoNotFitException(StreamsGroupStatusCode.MissingSourceTopics, $"Source topics {Named(missing)} are missing.");

            var decided = DecidePartitions(topology, partitionsOf);
            int Partitions(string topic) => partitionsOf(topic) ?? decided[topic];
            StreamsTopicInfo Decided(StreamsTopicInfo topic) => topic.Partitions != 0 ? topic : topic with { Partitions = decided[topic.Name] };

            var configured = topology with
            {
                Subtopologies =
                [
                    .. topology.Subtopologies.Select(s => s with
                    {
                        RepartitionSourceTopics = [.. s.RepartitionSourceTopics.Select(Decided)],
                        StateChangelogTopics = [.. s.StateChangelogTopics.Select(Decided)],
                    }),
                ],
            };

            var toCreate = new Dictionary<string, StreamsTopicInfo>(StringComparer.Ordinal);
            foreach (var topic in configured.Subtopologies.SelectMany(s => s.RepartitionSourceTopics.Concat(s.StateChangelogTopics)))
            {
                if (partitionsOf(topic.Name) is not { } existing)
                    toCreate[topic.Name] = topic;
                else if (existing != topic.Partitions)
                    throw new StreamsTopicsDoNotFitException(StreamsGroupStatusCode.IncorrectlyPartitionedTopics,
                        $"Existing topic {topic.Name} has different number of partitions: expected {topic.Partitions}, found {existing}");
            }

            return new StreamsTopologyConfiguration
            {
                Topology = configured,
                Fingerprint = fingerprint,
                TaskCounts = toCreate.Count > 0 ? new Dictionary<string, int>() : configured.Subtopologies.ToDictionary(
                    s => s.SubtopologyId, s => Sources(s).Max(Partitions), StringComparer.Ordinal),
                MissingInternalTopics = [.. toCreate.Values.OrderBy(t => t.Name, StringComparer.Ordinal)],
                Problem = toCreate.Count == 0 ? null : new StreamsGroupStatusInfo(StreamsGroupStatusCode.MissingInternalTopics,
                    $"Internal topics are missing: {Named([.. toCreate.Keys.Order(StringComparer.Ordinal)])}"),
            };
        }
        catch (StreamsTopicsDoNotFitException ex)
        {
            return new StreamsTopologyConfiguration
            {
                Topology = topology,
                Fingerprint = fingerprint,
                Problem = new StreamsGroupStatusInfo(ex.Code, ex.Message),
            };
        }
    }

    private static IEnumerable<string> Sources(StreamsSubtopology subtopology)
        => subtopology.SourceTopics.Concat(subtopology.RepartitionSourceTopics.Select(t => t.Name));

    private static Dictionary<string, int> DecidePartitions(StreamsTopology topology, Func<string, int?> partitionsOf)
    {
        var decided = RepartitionTopicPartitions(topology, partitionsOf);

        var fixedCount = topology.Subtopologies.SelectMany(s => s.RepartitionSourceTopics).Where(t => t.Partitions != 0)
            .Select(t => t.Name).ToHashSet(StringComparer.Ordinal);
        var repartition = topology.Subtopologies.SelectMany(s => s.RepartitionSourceTopics).Select(t => t.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var subtopology in topology.Subtopologies)
        {
            foreach (var group in subtopology.CopartitionGroups)
            {
                var topics = group.SourceTopics.Select(i => subtopology.SourceTopics[i])
                    .Concat(group.RepartitionSourceTopics.Select(i => subtopology.RepartitionSourceTopics[i].Name))
                    .Distinct(StringComparer.Ordinal).ToList();
                Copartition(topics, fixedCount, repartition, topic => partitionsOf(topic) ?? decided[topic], decided);
            }
        }

        foreach (var subtopology in topology.Subtopologies)
        {
            var tasks = Sources(subtopology).Select(t => partitionsOf(t) ?? decided[t]).DefaultIfEmpty(0).Max();
            if (tasks == 0)
                throw new InvalidStreamsTopologyException($"No source topics found for subtopology {subtopology.SubtopologyId}");
            foreach (var changelog in subtopology.StateChangelogTopics)
                decided[changelog.Name] = tasks;
        }
        return decided;
    }

    // A repartition topic has as many partitions as the subtopology that writes to it has tasks, unless the application
    // fixed them. Where that one reads a repartition topic itself, the count is found a step later.
    private static Dictionary<string, int> RepartitionTopicPartitions(StreamsTopology topology, Func<string, int?> partitionsOf)
    {
        var counts = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var topic in topology.Subtopologies.SelectMany(s => s.RepartitionSourceTopics).Where(t => t.Partitions != 0))
            counts[topic.Name] = topic.Partitions;

        bool open;
        do
        {
            open = false;
            var progress = false;
            foreach (var subtopology in topology.Subtopologies)
            {
                foreach (var sink in subtopology.RepartitionSinkTopics.Where(s => !counts.ContainsKey(s)))
                {
                    var known = subtopology.RepartitionSourceTopics.Where(t => counts.ContainsKey(t.Name)).Select(t => counts[t.Name])
                        .Concat(subtopology.SourceTopics.Select(partitionsOf).OfType<int>()).DefaultIfEmpty(0).Max();
                    if (known == 0)
                    {
                        open = true;
                        continue;
                    }
                    counts[sink] = known;
                    progress = true;
                }
            }
            if (open && !progress)
                throw new InvalidStreamsTopologyException(
                    "Failed to compute number of partitions for all repartition topics. There may be loops in the topology that cannot be resolved.");
        }
        while (open);

        if (topology.Subtopologies.SelectMany(s => s.RepartitionSourceTopics).Any(t => !counts.ContainsKey(t.Name)))
            throw new InvalidStreamsTopologyException(
                "Failed to compute number of partitions for all repartition topics, because a repartition source topic is never used as a sink topic.");
        return counts;
    }

    private static void Copartition(
        List<string> topics, HashSet<string> fixedCount, HashSet<string> repartition, Func<string, int> partitionsOf, Dictionary<string, int> decided)
    {
        if (topics.Count == 0)
            return;

        var given = topics.Where(t => !repartition.Contains(t)).ToList();
        if (given.Count == 0)
            given = [.. topics.Where(fixedCount.Contains)];
        int partitions;
        if (given.Count > 0)
        {
            partitions = partitionsOf(given[0]);
            if (given.Any(t => partitionsOf(t) != partitions))
                throw new StreamsTopicsDoNotFitException(StreamsGroupStatusCode.IncorrectlyPartitionedTopics,
                    "Following topics do not have the same number of partitions: ["
                    + string.Join(", ", given.Order(StringComparer.Ordinal).Select(t => $"{t}={partitionsOf(t)}")) + "]");
        }
        else
        {
            partitions = topics.Max(partitionsOf);
        }

        foreach (var topic in topics.Where(repartition.Contains))
        {
            if (fixedCount.Contains(topic) && partitionsOf(topic) != partitions)
                throw new StreamsTopicsDoNotFitException(StreamsGroupStatusCode.IncorrectlyPartitionedTopics,
                    $"Number of partitions [{partitionsOf(topic)}] of repartition topic [{topic}] doesn't match number of partitions [{partitions}] of the source topic.");
            decided[topic] = partitions;
        }
    }

    // The same after a restart and on another broker: it is kept with the group.
    private static long FingerprintOf(StreamsTopology topology, Func<string, int?> partitionsOf)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Span<byte> number = stackalloc byte[4];
        foreach (var topic in topology.Subtopologies
            .SelectMany(s => Sources(s).Concat(s.StateChangelogTopics.Select(t => t.Name)))
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            hash.AppendData(Encoding.UTF8.GetBytes(topic));
            BinaryPrimitives.WriteInt32BigEndian(number, partitionsOf(topic) ?? -1);
            hash.AppendData(number);
        }
        return BinaryPrimitives.ReadInt64BigEndian(hash.GetHashAndReset());
    }

    private static string Named(List<string> topics)
        => string.Join(", ", topics.Take(3)) + (topics.Count > 3 ? $" and {topics.Count - 3} additional topics" : string.Empty);
}

/// <summary>The topics of a topology are missing, or their partitions do not fit; it can run once they do.</summary>
public sealed class StreamsTopicsDoNotFitException(StreamsGroupStatusCode code, string message) : Exception(message)
{
    /// <summary>What a member is told.</summary>
    public StreamsGroupStatusCode Code { get; } = code;
}

/// <summary>A streams application's topology cannot be run: it has a loop, or a subtopology that reads nothing.</summary>
public sealed class InvalidStreamsTopologyException(string message) : Exception(message);
