using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>A mirror topic: its name here, the link that fills it, and the topic of the remote cluster it is a mirror of.</summary>
public sealed record MirrorTopicState(string Topic, string LinkId, string SourceTopic, int PartitionCount);

/// <summary>
/// The mirror topics of this broker's cluster: making one, and making it an ordinary topic. What is one is in the
/// topic's configuration (<see cref="MirrorTopicConfig"/>), so this holds nothing.
/// </summary>
public sealed partial class MirrorTopicManager(LogManager logManager, ILogger logger)
{
    private readonly ILogger _logger = logger;

    /// <summary>Creates a mirror of a topic of the remote cluster. False where a topic of that name exists already.</summary>
    /// <param name="linkId">The link that fills the mirror.</param>
    /// <param name="sourceTopic">The topic of the remote cluster.</param>
    /// <param name="partitionCount">The partitions it has.</param>
    /// <param name="topic">The name of the mirror; that of the topic it mirrors where none is given.</param>
    /// <param name="replicationFactor">The replicas of the mirror.</param>
    /// <param name="config">What the mirror is configured with.</param>
    /// <param name="cancellationToken">Cancels the wait for the topic.</param>
    public async Task<bool> CreateMirrorTopicAsync(
        string linkId, string sourceTopic, int partitionCount, string? topic = null, short replicationFactor = 1,
        IReadOnlyDictionary<string, string>? config = null, CancellationToken cancellationToken = default)
    {
        topic ??= sourceTopic;
        try
        {
            await logManager.CreateMirrorTopicAsync(
                topic, linkId, sourceTopic, partitionCount, replicationFactor, config, cancellationToken).ConfigureAwait(false);
        }
        catch (TopicExistsException)
        {
            LogTopicExists(LogSanitizer.Sanitize(topic), LogSanitizer.Sanitize(linkId));
            return false;
        }

        LogMirrorTopicCreated(LogSanitizer.Sanitize(topic), LogSanitizer.Sanitize(linkId), partitionCount);
        return true;
    }

    /// <summary>
    /// Makes a mirror an ordinary topic once it is not behind the remote cluster any more: a planned move.
    /// </summary>
    /// <param name="topic">The mirror.</param>
    /// <param name="lag">How many records it is behind now.</param>
    /// <param name="timeout">How long to wait for the lag to go.</param>
    /// <param name="lagChanged">Completes when the lag may have changed; without it the lag is asked for at intervals.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>
    /// The lag that was left: 0 where the topic was promoted, more where it was not and is a mirror still.
    /// <c>null</c> where it is no mirror.
    /// </returns>
    /// <remarks>It used to be promoted when the time was up, with whatever was missing then missing for good (#7).</remarks>
    public async Task<long?> PromoteMirrorTopicAsync(
        string topic, Func<CancellationToken, Task<long>> lag, TimeSpan timeout, Func<Task>? lagChanged = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lag);
        if (!IsMirrorTopic(topic))
        {
            LogNoMirror(LogSanitizer.Sanitize(topic));
            return null;
        }

        var start = TimeProvider.System.GetTimestamp();
        while (true)
        {
            // Taken before the look, so a fetch during it is not missed.
            var changed = lagChanged?.Invoke() ?? Task.Delay(TimeSpan.FromMilliseconds(250), cancellationToken);
            var behind = await lag(cancellationToken).ConfigureAwait(false);
            if (behind == 0)
                break;

            var left = timeout - TimeProvider.System.GetElapsedTime(start);
            if (left <= TimeSpan.Zero)
                return behind;
            LogWaitingForZeroLag(LogSanitizer.Sanitize(topic), behind);
            try
            {
                await changed.WaitAsync(left, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // The last look follows.
            }
        }

        if (!await logManager.StopMirroringAsync(topic, cancellationToken).ConfigureAwait(false))
            return null;
        LogMirrorTopicPromoted(LogSanitizer.Sanitize(topic));
        return 0;
    }

    /// <summary>
    /// Makes a mirror an ordinary topic at once, whatever it is behind: the remote cluster is lost. False where it is
    /// no mirror.
    /// </summary>
    public async Task<bool> FailoverMirrorTopicAsync(string topic, CancellationToken cancellationToken = default)
    {
        if (!await logManager.StopMirroringAsync(topic, cancellationToken).ConfigureAwait(false))
        {
            LogNoMirror(LogSanitizer.Sanitize(topic));
            return false;
        }

        LogMirrorTopicFailover(LogSanitizer.Sanitize(topic));
        return true;
    }

    /// <summary>Whether the topic is a mirror, which only its link writes to.</summary>
    public bool IsMirrorTopic(string topic) => logManager.KnownTopic(topic) is { IsMirror: true };

    /// <summary>The mirror of that name, <c>null</c> where it is none.</summary>
    public MirrorTopicState? GetMirrorTopicState(string topic)
        => logManager.KnownTopic(topic) is { IsMirror: true } metadata ? StateOf(metadata) : null;

    /// <summary>Every mirror topic.</summary>
    public IReadOnlyList<MirrorTopicState> GetMirrorTopics()
        => [.. logManager.KnownTopics().Where(t => t.IsMirror).Select(StateOf)];

    /// <summary>The mirrors a link fills.</summary>
    public IReadOnlyList<MirrorTopicState> GetMirrorTopicsForLink(string linkId)
        => [.. logManager.KnownTopics().Where(t => t.SourceLinkId == linkId).Select(StateOf)];

    private static MirrorTopicState StateOf(TopicMetadata topic)
        => new(topic.Name, topic.SourceLinkId!, topic.SourceTopic!, topic.PartitionCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "Created mirror topic {Topic} of link {LinkId} with {Partitions} partitions")]
    private partial void LogMirrorTopicCreated(string topic, string linkId, int partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Topic {Topic} exists and is no mirror of link {LinkId}, which leaves it alone")]
    private partial void LogTopicExists(string topic, string linkId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Topic {Topic} is not a mirror topic")]
    private partial void LogNoMirror(string topic);

    [LoggerMessage(Level = LogLevel.Information, Message = "Mirror topic {Topic} promoted to writable")]
    private partial void LogMirrorTopicPromoted(string topic);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Mirror topic {Topic} failed over to writable; records it was behind are missing")]
    private partial void LogMirrorTopicFailover(string topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Mirror topic {Topic} is {Lag} records behind; not promoted yet")]
    private partial void LogWaitingForZeroLag(string topic, long lag);
}
