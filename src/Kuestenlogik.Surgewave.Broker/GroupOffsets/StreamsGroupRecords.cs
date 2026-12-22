using Kuestenlogik.Surgewave.Broker.StreamsGroups;
using Kuestenlogik.Surgewave.Coordination.Streams;

namespace Kuestenlogik.Surgewave.Broker.GroupOffsets;

/// <summary>
/// A streams group's state (KIP-1071) as Kafka's StreamsGroup* records of <c>__consumer_offsets</c>: the group's epoch
/// (key version 17), each member's metadata (19), the target assignment's epoch (20), each member's target assignment
/// (21), each member's current assignment (22) and the topology (23), in Kafka's encoding
/// (<see cref="FlexibleRecordCodec"/>). A record without a value is a tombstone.
/// </summary>
/// <remarks>
/// Not kept, as in Kafka: the time of a member's last heartbeat (a coordinator that takes the group over gives every
/// member a session from then), the task offsets, the endpoint epoch and a requested shutdown. The topology's
/// description is not kept either; the members are asked for it again.
/// </remarks>
internal static class StreamsGroupRecords
{
    public const short GroupMetadataKeyVersion = 17;
    public const short MemberMetadataKeyVersion = 19;
    public const short TargetAssignmentMetadataKeyVersion = 20;
    public const short TargetAssignmentMemberKeyVersion = 21;
    public const short CurrentMemberAssignmentKeyVersion = 22;
    public const short TopologyKeyVersion = 23;

    private const uint ValidatedTopologyEpochTag = 0;
    private const uint AssignmentEpochsTag = 0;

    /// <summary>Whether a key of <c>__consumer_offsets</c> is one of a streams group's records.</summary>
    public static bool IsStreamsGroupKey(ReadOnlySpan<byte> key) =>
        key.Length >= 2 && FlexibleRecordCodec.KeyVersion(key) is GroupMetadataKeyVersion
            or (>= MemberMetadataKeyVersion and <= TopologyKeyVersion);

    /// <summary>Every record of the group's state as it is now.</summary>
    public static List<(byte[] Key, byte[] Value)> Of(StreamsGroupState group)
    {
        var records = new List<(byte[], byte[])>
        {
            (FlexibleRecordCodec.Key(GroupMetadataKeyVersion, group.GroupId), FlexibleRecordCodec.Value(
                w =>
                {
                    w.Int32(group.GroupEpoch);
                    w.Int64(group.TopicsFingerprint);
                },
                [(ValidatedTopologyEpochTag, Raw(w => w.Int32(group.ValidatedTopologyEpoch)))])),
            (FlexibleRecordCodec.Key(TargetAssignmentMetadataKeyVersion, group.GroupId), FlexibleRecordCodec.Value(w => w.Int32(group.AssignmentEpoch))),
        };
        if (group.Topology is { } topology)
            records.Add((FlexibleRecordCodec.Key(TopologyKeyVersion, group.GroupId), FlexibleRecordCodec.Value(w => Write(w, topology))));

        foreach (var member in group.Members.Values.OrderBy(m => m.MemberId, StringComparer.Ordinal))
        {
            records.Add((FlexibleRecordCodec.Key(MemberMetadataKeyVersion, group.GroupId, member.MemberId), FlexibleRecordCodec.Value(w =>
            {
                w.NullableString(member.InstanceId);
                w.NullableString(member.RackId);
                w.String(member.ClientId);
                w.String(member.ClientHost);
                w.Int32(member.RebalanceTimeoutMs);
                w.Int32(member.TopologyEpoch);
                w.String(member.ProcessId);
                // A nullable struct: a byte that says whether it is there, then its fields.
                w.Int8((sbyte)(member.UserEndpoint is null ? -1 : 1));
                if (member.UserEndpoint is { } endpoint)
                {
                    w.String(endpoint.Host);
                    w.Int16(unchecked((short)endpoint.Port));
                    w.TaggedFields([]);
                }
                Write(w, [.. member.ClientTags.OrderBy(t => t.Key, StringComparer.Ordinal)]);
            })));
            records.Add((FlexibleRecordCodec.Key(TargetAssignmentMemberKeyVersion, group.GroupId, member.MemberId), FlexibleRecordCodec.Value(w =>
            {
                Write(w, member.TargetActive);
                Write(w, member.TargetStandby);
                Write(w, []); // warm-up tasks: this broker gives none
            })));
            records.Add((FlexibleRecordCodec.Key(CurrentMemberAssignmentKeyVersion, group.GroupId, member.MemberId), FlexibleRecordCodec.Value(w =>
            {
                w.Int32(member.MemberEpoch);
                w.Int32(member.PreviousMemberEpoch);
                w.Int8((sbyte)member.State);
                Write(w, member.Active.Keys, member.Active);
                Write(w, member.Standby);
                Write(w, []);
                Write(w, member.ActivePendingRevocation.Keys, member.ActivePendingRevocation);
                Write(w, member.StandbyPendingRevocation);
                Write(w, []);
            })));
        }
        return records;
    }

    /// <summary>The group the records describe, null when they name no group epoch: there is none.</summary>
    public static StreamsGroupState? Read(string groupId, IEnumerable<(byte[] Key, byte[] Value)> records)
    {
        StreamsGroupState? group = null;
        StreamsTopology? topology = null;
        var assignmentEpoch = 0;
        var members = new Dictionary<string, StreamsGroupMember>(StringComparer.Ordinal);
        var known = new HashSet<string>(StringComparer.Ordinal);
        StreamsGroupMember Member(string id) => members.TryGetValue(id, out var m) ? m : members[id] = new StreamsGroupMember { MemberId = id };

        foreach (var (key, value) in records)
        {
            if (value.Length == 0 || !IsStreamsGroupKey(key))
                continue;
            var memberId = FlexibleRecordCodec.SecondKeyString(key) ?? string.Empty;
            var r = new FlexibleReader(value);
            switch (FlexibleRecordCodec.KeyVersion(key))
            {
                case GroupMetadataKeyVersion:
                    group = new StreamsGroupState { GroupId = groupId, GroupEpoch = r.Int32(), TopicsFingerprint = r.Int64() };
                    if (r.TaggedFields().TryGetValue(ValidatedTopologyEpochTag, out var validated))
                        group.ValidatedTopologyEpoch = new FlexibleReader(validated, 0).Int32();
                    break;
                case TargetAssignmentMetadataKeyVersion:
                    assignmentEpoch = r.Int32();
                    break;
                case TopologyKeyVersion:
                    topology = ReadTopology(ref r);
                    break;
                case MemberMetadataKeyVersion:
                {
                    var m = Member(memberId);
                    m.InstanceId = r.NullableString();
                    m.RackId = r.NullableString();
                    m.ClientId = r.String();
                    m.ClientHost = r.String();
                    m.RebalanceTimeoutMs = r.Int32();
                    m.TopologyEpoch = r.Int32();
                    m.ProcessId = r.String();
                    if (r.Int8() >= 0)
                    {
                        m.UserEndpoint = new StreamsEndpoint(r.String(), unchecked((ushort)r.Int16()));
                        _ = r.TaggedFields();
                    }
                    m.ClientTags = ReadPairs(ref r).ToDictionary(StringComparer.Ordinal);
                    known.Add(memberId);
                    break;
                }
                case TargetAssignmentMemberKeyVersion:
                {
                    var m = Member(memberId);
                    m.TargetActive = [.. ReadTasks(ref r).Keys];
                    m.TargetStandby = [.. ReadTasks(ref r).Keys];
                    break;
                }
                case CurrentMemberAssignmentKeyVersion:
                {
                    var m = Member(memberId);
                    m.MemberEpoch = r.Int32();
                    m.PreviousMemberEpoch = r.Int32();
                    m.State = (StreamsMemberState)r.Int8();
                    m.Active = ReadTasks(ref r, m.MemberEpoch);
                    m.Standby = [.. ReadTasks(ref r).Keys];
                    _ = ReadTasks(ref r);
                    m.ActivePendingRevocation = ReadTasks(ref r, m.MemberEpoch);
                    m.StandbyPendingRevocation = [.. ReadTasks(ref r).Keys];
                    break;
                }
            }
        }

        if (group is null)
            return null;
        group.AssignmentEpoch = assignmentEpoch;
        group.Topology = topology;
        foreach (var member in members.Values.Where(m => known.Contains(m.MemberId)))
            group.Members[member.MemberId] = member;
        return group;
    }

    /// <summary>
    /// The topology in an order of its own, whatever order a client names its parts in: clients keep them in sets, so
    /// two members of one application name the same topology differently.
    /// </summary>
    public static StreamsTopology Ordered(StreamsTopology topology) => topology with
    {
        Subtopologies = [.. topology.Subtopologies.OrderBy(s => s.SubtopologyId, StringComparer.Ordinal).Select(s =>
        {
            string[] sources = [.. s.SourceTopics.Order(StringComparer.Ordinal)];
            StreamsTopicInfo[] repartition = [.. Ordered(s.RepartitionSourceTopics)];
            return s with
            {
                SourceTopics = sources,
                StateChangelogTopics = [.. Ordered(s.StateChangelogTopics)],
                RepartitionSinkTopics = [.. s.RepartitionSinkTopics.Order(StringComparer.Ordinal)],
                RepartitionSourceTopics = repartition,
                CopartitionGroups =
                [
                    .. s.CopartitionGroups.Select(g => new StreamsCopartitionGroup(
                        [.. g.SourceTopics.Select(i => (short)Array.IndexOf(sources, s.SourceTopics[i])).Order()],
                        [.. g.RepartitionSourceTopics.Select(i => (short)Array.FindIndex(repartition, t => t.Name == s.RepartitionSourceTopics[i].Name)).Order()]))
                        .OrderBy(g => string.Join(',', g.SourceTopics) + ';' + string.Join(',', g.RepartitionSourceTopics), StringComparer.Ordinal),
                ],
            };
        })],
    };

    private static IEnumerable<StreamsTopicInfo> Ordered(IEnumerable<StreamsTopicInfo> topics)
        => topics.OrderBy(t => t.Name, StringComparer.Ordinal)
            .Select(t => t with { Configs = [.. t.Configs.OrderBy(c => c.Key, StringComparer.Ordinal)] });

    /// <summary>Whether two topologies in <see cref="Ordered(StreamsTopology)"/> form are the same.</summary>
    public static bool AreSame(StreamsTopology one, StreamsTopology other)
        => Raw(w => Write(w, one)).AsSpan().SequenceEqual(Raw(w => Write(w, other)));

    // Kafka's TaskIds: a subtopology and its partitions, the epochs the member got the tasks in as a tagged field.
    private static void Write(FlexibleWriter w, IEnumerable<StreamsTask> tasks, Dictionary<StreamsTask, int>? epochs = null)
        => w.Array([.. tasks.GroupBy(t => t.Subtopology).OrderBy(g => g.Key, StringComparer.Ordinal)], (w2, subtopology) =>
        {
            int[] partitions = [.. subtopology.Select(t => t.Partition).Order()];
            w2.String(subtopology.Key);
            w2.Array(partitions, (w3, p) => w3.Int32(p));
            w2.TaggedFields(epochs is null
                ? []
                : [(AssignmentEpochsTag, Raw(w3 => w3.Array(partitions, (w4, p) => w4.Int32(epochs[new StreamsTask(subtopology.Key, p)]))))]);
        });

    private static Dictionary<StreamsTask, int> ReadTasks(ref FlexibleReader r, int epochOtherwise = 0)
    {
        var tasks = new Dictionary<StreamsTask, int>();
        var count = r.ArrayCount();
        for (var i = 0; i < count; i++)
        {
            var subtopology = r.String();
            var partitions = ReadInts(ref r);
            var epochs = r.TaggedFields().TryGetValue(AssignmentEpochsTag, out var tagged) ? ReadInts(tagged) : [];
            for (var p = 0; p < partitions.Length; p++)
                tasks[new StreamsTask(subtopology, partitions[p])] = p < epochs.Length ? epochs[p] : epochOtherwise;
        }
        return tasks;
    }

    private static int[] ReadInts(byte[] value)
    {
        var r = new FlexibleReader(value, 0);
        return ReadInts(ref r);
    }

    private static int[] ReadInts(ref FlexibleReader r)
    {
        var values = new int[r.ArrayCount()];
        for (var i = 0; i < values.Length; i++)
            values[i] = r.Int32();
        return values;
    }

    private static void Write(FlexibleWriter w, StreamsTopology topology)
    {
        w.Int32(topology.Epoch);
        w.Array(topology.Subtopologies, (w2, s) =>
        {
            w2.String(s.SubtopologyId);
            w2.Array(s.SourceTopics, (w3, t) => w3.String(t));
            w2.Array(s.SourceTopicRegex, (w3, t) => w3.String(t));
            w2.Array(s.StateChangelogTopics, Write);
            w2.Array(s.RepartitionSinkTopics, (w3, t) => w3.String(t));
            w2.Array(s.RepartitionSourceTopics, Write);
            w2.Array(s.CopartitionGroups, (w3, g) =>
            {
                w3.Array(g.SourceTopics, (w4, i) => w4.Int16(i));
                w3.Array(Array.Empty<short>(), (w4, i) => w4.Int16(i)); // of the patterns, which are refused
                w3.Array(g.RepartitionSourceTopics, (w4, i) => w4.Int16(i));
                w3.TaggedFields([]);
            });
            w2.TaggedFields([]);
        });
    }

    private static void Write(FlexibleWriter w, StreamsTopicInfo topic)
    {
        w.String(topic.Name);
        w.Int32(topic.Partitions);
        w.Int16(topic.ReplicationFactor);
        Write(w, topic.Configs);
        w.TaggedFields([]);
    }

    private static void Write(FlexibleWriter w, IReadOnlyCollection<KeyValuePair<string, string>> pairs) => w.Array(pairs, (w2, pair) =>
    {
        w2.String(pair.Key);
        w2.String(pair.Value);
        w2.TaggedFields([]);
    });

    private static StreamsTopology ReadTopology(ref FlexibleReader r)
    {
        var epoch = r.Int32();
        var subtopologies = new StreamsSubtopology[r.ArrayCount()];
        for (var i = 0; i < subtopologies.Length; i++)
        {
            var id = r.String();
            subtopologies[i] = new StreamsSubtopology(id, r.StringArray())
            {
                SourceTopicRegex = r.StringArray(),
                StateChangelogTopics = ReadTopics(ref r),
                RepartitionSinkTopics = r.StringArray(),
                RepartitionSourceTopics = ReadTopics(ref r),
                CopartitionGroups = ReadCopartitionGroups(ref r),
            };
            _ = r.TaggedFields();
        }
        return new StreamsTopology(epoch, subtopologies);
    }

    private static StreamsTopicInfo[] ReadTopics(ref FlexibleReader r)
    {
        var topics = new StreamsTopicInfo[r.ArrayCount()];
        for (var i = 0; i < topics.Length; i++)
        {
            topics[i] = new StreamsTopicInfo(r.String(), r.Int32(), r.Int16(), ReadPairs(ref r));
            _ = r.TaggedFields();
        }
        return topics;
    }

    private static StreamsCopartitionGroup[] ReadCopartitionGroups(ref FlexibleReader r)
    {
        var groups = new StreamsCopartitionGroup[r.ArrayCount()];
        for (var i = 0; i < groups.Length; i++)
        {
            var sources = ReadShorts(ref r);
            _ = ReadShorts(ref r);
            groups[i] = new StreamsCopartitionGroup(sources, ReadShorts(ref r));
            _ = r.TaggedFields();
        }
        return groups;
    }

    private static short[] ReadShorts(ref FlexibleReader r)
    {
        var values = new short[r.ArrayCount()];
        for (var i = 0; i < values.Length; i++)
            values[i] = r.Int16();
        return values;
    }

    private static KeyValuePair<string, string>[] ReadPairs(ref FlexibleReader r)
    {
        var pairs = new KeyValuePair<string, string>[r.ArrayCount()];
        for (var i = 0; i < pairs.Length; i++)
        {
            pairs[i] = new(r.String(), r.String());
            _ = r.TaggedFields();
        }
        return pairs;
    }

    private static byte[] Raw(Action<FlexibleWriter> write)
    {
        var writer = new FlexibleWriter();
        write(writer);
        return writer.ToArray();
    }
}
