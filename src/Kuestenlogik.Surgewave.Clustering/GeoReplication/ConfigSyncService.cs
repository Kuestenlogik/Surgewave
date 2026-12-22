using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// Gives the mirror topics of a link the configuration of the topics they mirror: retention, compaction, the largest
/// message and what else says how the records are kept.
/// </summary>
public sealed partial class ConfigSyncService(ClusterLink link, LogManager logManager, MirrorTopicManager mirrors, ILogger logger)
{
    private readonly ILogger _logger = logger;

    // What says how a cluster replicates a topic is of that cluster alone.
    private static readonly HashSet<string> OfEachCluster = new(StringComparer.OrdinalIgnoreCase)
    {
        "min.insync.replicas",
        "unclean.leader.election.enable",
        "leader.replication.throttled.replicas",
        "follower.replication.throttled.replicas",
        "remote.storage.enable",
        "local.retention.ms",
        "local.retention.bytes",
        "storage.mode",
    };

    /// <summary>Of a topic's configuration, what its mirror gets.</summary>
    internal static Dictionary<string, string> Mirrored(IReadOnlyDictionary<string, string> config)
        => config.Where(c => IsMirrored(c.Key)).ToDictionary(c => c.Key, c => c.Value, StringComparer.Ordinal);

    private static bool IsMirrored(string name)
        => !OfEachCluster.Contains(name) && !MirrorTopicConfig.IsReserved(name)
            && !name.StartsWith("confluent.", StringComparison.OrdinalIgnoreCase);

    /// <summary>Compares every mirror with the topic it mirrors, and changes those that differ. The number changed.</summary>
    public async Task<int> SyncAsync(CancellationToken cancellationToken)
    {
        var topics = mirrors.GetMirrorTopicsForLink(link.LinkId);
        if (topics.Count == 0)
            return 0;

        var remote = await link.Remote.TopicConfigsAsync([.. topics.Select(t => t.SourceTopic).Distinct()], cancellationToken).ConfigureAwait(false);
        var changed = 0;
        foreach (var mirror in topics)
        {
            if (!remote.TryGetValue(mirror.SourceTopic, out var theirs) || logManager.GetTopicConfig(mirror.Topic) is not { } ours)
                continue;

            var set = Mirrored(theirs).Where(c => ours.GetValueOrDefault(c.Key) != c.Value).ToDictionary(c => c.Key, c => c.Value);
            var removed = ours.Keys.Where(name => IsMirrored(name) && !theirs.ContainsKey(name)).ToList();
            if (set.Count == 0 && removed.Count == 0)
                continue;

            await logManager.UpdateTopicConfigAsync(mirror.Topic, set, removed, cancellationToken).ConfigureAwait(false);
            changed++;
            LogConfigTaken(LogSanitizer.Sanitize(mirror.Topic), set.Count, removed.Count, LogSanitizer.Sanitize(link.LinkId));
        }
        return changed;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Mirror topic {Topic} took over {Set} configuration entries and lost {Removed}, over link {LinkId}")]
    private partial void LogConfigTaken(string topic, int set, int removed, string linkId);
}
