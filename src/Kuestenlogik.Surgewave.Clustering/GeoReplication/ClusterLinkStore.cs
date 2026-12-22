using System.Text.Json;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>What is kept of a link: how it was set up, unless the broker's configuration says so, and whether it is paused.</summary>
internal sealed record StoredClusterLink(ClusterLinkConfig? Config, bool Paused);

/// <summary>
/// Keeps the cluster links that were made at runtime, and which of all are paused (#7), as configuration of an internal
/// topic without records. So every broker of a cluster has them, and has them again after a restart.
/// </summary>
/// <remarks>No password is kept here: the configuration of a topic can be described.</remarks>
internal sealed class ClusterLinkStore(LogManager logManager)
{
    public const string Topic = "__cluster_links";
    private const string EntryPrefix = "link.";

    public IReadOnlyDictionary<string, StoredClusterLink> Read()
    {
        var links = new Dictionary<string, StoredClusterLink>(StringComparer.Ordinal);
        foreach (var (name, value) in logManager.GetTopicConfig(Topic) ?? [])
        {
            if (name.StartsWith(EntryPrefix, StringComparison.Ordinal)
                && JsonSerializer.Deserialize(value, ClusteringJsonContext.Default.StoredClusterLink) is { } link)
                links[name[EntryPrefix.Length..]] = link;
        }
        return links;
    }

    /// <summary>Keeps the link as it is given, or forgets it.</summary>
    public async Task WriteAsync(string linkId, StoredClusterLink? link, CancellationToken cancellationToken)
    {
        if (logManager.KnownTopic(Topic) is null)
        {
            if (link is null)
                return;
            try
            {
                await logManager.CreateTopicAsync(Topic, 1, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (TopicExistsException)
            {
                // Made by another broker at the same moment.
            }
        }

        // An empty value takes the entry out.
        await logManager.UpdateTopicConfigAsync(
            Topic,
            new Dictionary<string, string>
            {
                [EntryPrefix + linkId] = link is null ? "" : JsonSerializer.Serialize(link, ClusteringJsonContext.Default.StoredClusterLink),
            },
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
