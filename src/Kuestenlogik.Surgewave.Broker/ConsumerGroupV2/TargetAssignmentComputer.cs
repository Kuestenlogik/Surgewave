using System.Collections.Concurrent;
using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Broker.Native.Assignors;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;

/// <summary>
/// Bridges the KIP-848 group state (which uses topic IDs) to the broker-internal
/// <see cref="IPartitionAssignor"/> abstraction (which uses topic names) and applies
/// the resulting assignments back onto the group members' <c>TargetAssignment</c>.
/// </summary>
internal sealed class TargetAssignmentComputer(LogManager logManager)
{
    private ClusterView? _cluster;

    // The rack each broker was last seen in. A broker that fails leaves the cluster state and comes back into it; its
    // partitions have not moved for that, and the group is not to be assigned twice.
    private readonly ConcurrentDictionary<int, string?> _rackOfBroker = new();

    /// <summary>Where the partitions' replicas are, for an assignor that asks for their racks (#132).</summary>
    public void SetClusterView(ClusterView? cluster) => Volatile.Write(ref _cluster, cluster);

    /// <summary>
    /// What the topics the group subscribes to look like, as far as its assignment depends on it: which there are, how
    /// many partitions each has and, for the rack-aware assignor, in which racks. Two values differ when the group
    /// has to be assigned anew although no member changed.
    /// </summary>
    public int FingerprintOf(ConsumerGroupV2State group)
    {
        var hash = new HashCode();
        var racksOf = RacksFor(group);
        foreach (var topic in CollectSubscribedTopics(group).Order(StringComparer.Ordinal))
        {
            if (logManager.GetTopicMetadata(topic) is not { } metadata)
                continue;

            hash.Add(metadata.TopicId);
            hash.Add(metadata.PartitionCount);
            for (var p = 0; racksOf is not null && p < metadata.PartitionCount; p++)
            {
                foreach (var rack in racksOf(new AssignedPartition(topic, p)))
                    hash.Add(rack, StringComparer.Ordinal);
            }
        }

        return hash.ToHashCode();
    }

    /// <summary>Whether the group's assignor looks at racks, and this broker knows them.</summary>
    public bool LooksAtRacks(ConsumerGroupV2State group) => RacksFor(group) is not null;

    private Func<AssignedPartition, IReadOnlyList<string?>>? RacksFor(ConsumerGroupV2State group)
    {
        if (Volatile.Read(ref _cluster) is not { } cluster
            || PartitionAssignorFactory.GetAssignor(group.AssignorName) is not RackAwareAssignor)
            return null;

        foreach (var broker in cluster.Brokers)
            _rackOfBroker[broker.Broker.BrokerId] = broker.Broker.Rack;
        return partition => cluster.Partition(new TopicPartition { Topic = partition.Topic, Partition = partition.Partition }) is { } known
            ? [.. known.Replicas.Select(id => _rackOfBroker.GetValueOrDefault(id))]
            : [];
    }

    /// <summary>
    /// Recomputes the target assignment for every member of <paramref name="group"/>
    /// using the assignor selected by <c>group.AssignorName</c>. Members keep their
    /// previous target as user-data so sticky/cooperative-sticky can preserve it.
    /// </summary>
    public void Compute(ConsumerGroupV2State group)
    {
        if (group.Members.Count == 0)
        {
            // KAFKA-20442 invariant: empty group => GroupEpoch == AssignmentEpoch.
            // Java/Kafka writes a TargetAssignmentMetadataRecord(groupEpoch, ts=0) here;
            // for us the field update is enough, because persisting the whole group state
            // happens at the caller.
            group.AssignmentEpoch = group.GroupEpoch;
            return;
        }

        var subscribedTopics = CollectSubscribedTopics(group);
        var (topicPartitionCounts, topicNameToId, topicIdToName) =
            ResolveTopicMetadata(subscribedTopics);

        var subscriptions = BuildMemberSubscriptions(group, topicIdToName);

        var assignor = PartitionAssignorFactory.GetAssignor(group.AssignorName);
        List<string> topics = [.. topicPartitionCounts.Keys];
        var assignedByMember = assignor is RackAwareAssignor rackAware && RacksFor(group) is { } racksOf
            ? rackAware.Assign(topics, topicPartitionCounts, subscriptions, racksOf)
            : assignor.Assign(topics, topicPartitionCounts, subscriptions);

        ApplyAssignment(group, assignedByMember, topicNameToId);
        group.AssignmentEpoch = group.GroupEpoch;
    }

    private static HashSet<string> CollectSubscribedTopics(ConsumerGroupV2State group)
    {
        var topics = new HashSet<string>(StringComparer.Ordinal);
        foreach (var member in group.Members.Values)
        {
            foreach (var topic in member.SubscribedTopicNames)
            {
                topics.Add(topic);
            }
        }
        return topics;
    }

    private (Dictionary<string, int> Counts, Dictionary<string, Guid> NameToId, Dictionary<Guid, string> IdToName)
        ResolveTopicMetadata(HashSet<string> subscribedTopics)
    {
        var counts = new Dictionary<string, int>(subscribedTopics.Count, StringComparer.Ordinal);
        var nameToId = new Dictionary<string, Guid>(subscribedTopics.Count, StringComparer.Ordinal);
        var idToName = new Dictionary<Guid, string>(subscribedTopics.Count);

        foreach (var topic in subscribedTopics)
        {
            var metadata = logManager.GetTopicMetadata(topic);
            if (metadata == null) continue;

            counts[topic] = metadata.PartitionCount;
            nameToId[topic] = metadata.TopicId;
            idToName[metadata.TopicId] = topic;
        }

        return (counts, nameToId, idToName);
    }

    private static List<MemberSubscription> BuildMemberSubscriptions(
        ConsumerGroupV2State group,
        Dictionary<Guid, string> topicIdToName)
    {
        var subscriptions = new List<MemberSubscription>(group.Members.Count);
        foreach (var member in group.Members.Values)
        {
            var userData = SerializePreviousAssignment(member.TargetAssignment, topicIdToName);
            subscriptions.Add(new MemberSubscription(
                member.MemberId,
                [.. member.SubscribedTopicNames],
                userData,
                member.RackId));
        }
        return subscriptions;
    }

    private static void ApplyAssignment(
        ConsumerGroupV2State group,
        Dictionary<string, List<AssignedPartition>> assignedByMember,
        Dictionary<string, Guid> topicNameToId)
    {
        foreach (var member in group.Members.Values)
        {
            if (!assignedByMember.TryGetValue(member.MemberId, out var partitions))
            {
                member.TargetAssignment = [];
                continue;
            }

            // KIP-1251 — snapshot the previous (topic, partition) -> epoch map
            // BEFORE overwriting TargetAssignment so partitions that stay with
            // the same member keep their stable per-partition epoch. Newly
            // assigned partitions get the group's current AssignmentEpoch.
            var previousEpochs = new Dictionary<(Guid TopicId, int Partition), int>();
            foreach (var prev in member.TargetAssignment)
            {
                if (prev.AssignmentEpochs is null || prev.AssignmentEpochs.Count != prev.Partitions.Count) continue;
                for (int i = 0; i < prev.Partitions.Count; i++)
                {
                    previousEpochs[(prev.TopicId, prev.Partitions[i])] = prev.AssignmentEpochs[i];
                }
            }

            member.TargetAssignment = GroupByTopic(partitions, topicNameToId, group.GroupEpoch, previousEpochs);
        }
    }

    private static List<TopicPartitionAssignment> GroupByTopic(
        List<AssignedPartition> partitions,
        Dictionary<string, Guid> topicNameToId,
        int currentGroupEpoch,
        Dictionary<(Guid TopicId, int Partition), int> previousEpochs)
    {
        if (partitions.Count == 0) return [];

        var byTopic = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        foreach (var p in partitions)
        {
            if (!byTopic.TryGetValue(p.Topic, out var list))
            {
                list = [];
                byTopic[p.Topic] = list;
            }
            list.Add(p.Partition);
        }

        var result = new List<TopicPartitionAssignment>(byTopic.Count);
        foreach (var (topic, parts) in byTopic)
        {
            if (!topicNameToId.TryGetValue(topic, out var id)) continue;
            parts.Sort();
            // KIP-1251 — pair every partition with an epoch: stable when the
            // member still owns it, fresh group-epoch when newly assigned.
            var epochs = new List<int>(parts.Count);
            foreach (var p in parts)
            {
                epochs.Add(previousEpochs.TryGetValue((id, p), out var e) ? e : currentGroupEpoch);
            }
            result.Add(new TopicPartitionAssignment
            {
                TopicId = id,
                Partitions = parts,
                AssignmentEpochs = epochs,
            });
        }
        return result;
    }

    /// <summary>
    /// Serialises the previous target assignment into the format
    /// <see cref="StickyAssignor"/> reads from <c>UserData</c>:
    /// <c>[topicCount(2)][topicLen(2)][topic][partitionCount(4)][partition(4)…]</c>.
    /// Only topics that resolve to a known name are emitted.
    /// </summary>
    internal static byte[] SerializePreviousAssignment(
        List<TopicPartitionAssignment> previous,
        Dictionary<Guid, string> topicIdToName)
    {
        if (previous.Count == 0) return [];

        var resolved = new List<(string Topic, List<int> Partitions)>(previous.Count);
        foreach (var topic in previous)
        {
            if (!topicIdToName.TryGetValue(topic.TopicId, out var name)) continue;
            resolved.Add((name, topic.Partitions));
        }
        if (resolved.Count == 0) return [];

        var size = 2;
        foreach (var (topic, partitions) in resolved)
        {
            size += 2 + Encoding.UTF8.GetByteCount(topic) + 4 + partitions.Count * 4;
        }

        var buffer = new byte[size];
        var span = buffer.AsSpan();
        var pos = 0;

        BinaryPrimitives.WriteInt16BigEndian(span[pos..], (short)resolved.Count);
        pos += 2;

        foreach (var (topic, partitions) in resolved)
        {
            var topicLen = Encoding.UTF8.GetByteCount(topic);
            BinaryPrimitives.WriteInt16BigEndian(span[pos..], (short)topicLen);
            pos += 2;
            Encoding.UTF8.GetBytes(topic, span[pos..]);
            pos += topicLen;

            BinaryPrimitives.WriteInt32BigEndian(span[pos..], partitions.Count);
            pos += 4;
            foreach (var p in partitions)
            {
                BinaryPrimitives.WriteInt32BigEndian(span[pos..], p);
                pos += 4;
            }
        }

        return buffer;
    }
}
