using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// Commits the offsets of the remote cluster's consumer groups here, for the topics a link mirrors, so a group that is
/// moved to this cluster goes on where it was. A record has the same offset in both, so there is nothing to translate.
/// </summary>
public sealed partial class ConsumerOffsetSyncService(
    ClusterLink link, LogManager logManager, MirrorTopicManager mirrors, ClusterLinkBroker broker, ILogger logger)
{
    private readonly ILogger _logger = logger;

    // What was committed here last. A group whose offset is another one now has been here itself.
    private readonly Dictionary<(string Group, TopicPartition Partition), long> _committed = [];

    /// <summary>
    /// Takes over the offsets of the groups that this broker coordinates. The number of offsets committed.
    /// </summary>
    public async Task<int> SyncAsync(CancellationToken cancellationToken)
    {
        if (broker.Groups is not { } groups)
            return 0;
        var topics = mirrors.GetMirrorTopicsForLink(link.LinkId);
        if (topics.Count == 0)
            return 0;

        var filter = TopicFilterPattern.Compile(link.Config.ConsumerGroupFilter);
        var mine = (await link.Remote.GroupsAsync(cancellationToken).ConfigureAwait(false))
            .Where(g => broker.Coordinates(g) && TopicFilterPattern.Matches(filter, g)).ToList();
        if (mine.Count == 0)
            return 0;

        var mirrorsOf = topics.ToLookup(t => t.SourceTopic, StringComparer.Ordinal);
        var known = topics.Select(t => logManager.KnownTopic(t.Topic)).OfType<TopicMetadata>().ToList();
        var ends = await broker.EndsAsync(logManager, known, cancellationToken).ConfigureAwait(false);
        var committed = 0;
        foreach (var group in mine)
        {
            var theirs = await link.Remote.GroupOffsetsAsync(group, cancellationToken).ConfigureAwait(false);
            var wanted = new Dictionary<TopicPartition, long>();
            foreach (var ((source, partition), offset) in theirs)
            {
                foreach (var mirror in mirrorsOf[source])
                {
                    // Not past what is here: after a failover the consumer would be told that there is no such offset,
                    // and go on at the end or the beginning.
                    var here = new TopicPartition { Topic = mirror.Topic, Partition = partition };
                    if (ends.TryGetValue(here, out var end))
                        wanted[here] = Math.Min(offset, end);
                }
            }
            committed += await CommitAsync(groups, group, wanted, cancellationToken).ConfigureAwait(false);
        }
        return committed;
    }

    private async Task<int> CommitAsync(
        IConsumerGroupCoordinator groups, string group, Dictionary<TopicPartition, long> wanted, CancellationToken cancellationToken)
    {
        if (wanted.Count == 0)
            return 0;

        var ours = groups.FetchOffsets(new OffsetFetchCommand
        {
            UseTopicId = false,
            Groups = [new OffsetFetchGroupRequest { GroupId = group, Topics = null }],
        }).Groups[0];
        if (ours.Status is not (ConsumerGroupErrorStatus.None or ConsumerGroupErrorStatus.GroupIdNotFound))
            return 0;
        var current = ours.Topics.SelectMany(t => t.Partitions.Select(p => (t.Topic, p)))
            .Where(o => o.p.CommittedOffset >= 0)
            .ToDictionary(o => new TopicPartition { Topic = o.Topic, Partition = o.p.PartitionIndex }, o => o.p.CommittedOffset);

        var due = wanted.Where(w =>
        {
            if (!current.TryGetValue(w.Key, out var now))
                return true;
            // Forward always; back only where the group was not here itself meanwhile, but was set back over there.
            return w.Value > now || w.Value < now && _committed.TryGetValue((group, w.Key), out var last) && last == now;
        }).ToList();
        if (due.Count == 0)
            return 0;

        // As a consumer outside any generation, which the coordinator refuses for a group that has members here.
        var result = await groups.CommitOffsetsAsync(new OffsetCommitCommand
        {
            GroupId = group,
            MemberId = "",
            GenerationIdOrMemberEpoch = -1,
            UseTopicId = false,
            Topics =
            [
                .. due.GroupBy(d => d.Key.Topic, StringComparer.Ordinal).Select(t => new OffsetCommitTopic
                {
                    Topic = t.Key,
                    TopicId = Guid.Empty,
                    Partitions = [.. t.Select(d => new OffsetCommitPartition(d.Key.Partition, d.Value))],
                }),
            ],
        }, cancellationToken).ConfigureAwait(false);

        var taken = 0;
        foreach (var topic in result.Topics)
        {
            foreach (var partition in topic.Partitions.Where(p => p.Status == ConsumerGroupErrorStatus.None))
            {
                var here = new TopicPartition { Topic = topic.Topic, Partition = partition.PartitionIndex };
                _committed[(group, here)] = wanted[here];
                taken++;
            }
        }
        LogOffsetsTaken(LogSanitizer.Sanitize(group), taken, due.Count, LogSanitizer.Sanitize(link.LinkId));
        return taken;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Consumer group {Group}: {Taken} of {Due} offsets taken over from link {LinkId}")]
    private partial void LogOffsetsTaken(string group, int taken, int due, string linkId);
}
