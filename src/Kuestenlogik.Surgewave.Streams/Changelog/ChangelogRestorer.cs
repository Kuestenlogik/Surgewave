using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Streams.Runtime;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Streams.Changelog;

/// <summary>
/// Restores changelog-backed state stores from their changelog topics, for the partitions of the input that an instance
/// has been given. Fires <see cref="IStateRestoreListener"/> callbacks for progress tracking.
/// </summary>
internal sealed class ChangelogRestorer(
    SurgewaveNativeClient client, StreamsConfig config, StreamsMetrics metrics, ILogger logger)
{
    private const int FetchMaxBytes = 1024 * 1024;
    private const int FetchMaxWaitMs = 500;

    /// <summary>
    /// Creates the changelog topics that are not there yet, with a partition for each of the input.
    /// </summary>
    public async Task CreateTopicsAsync(
        IEnumerable<IChangelogBacked> stores, IEnumerable<string> inputTopics, CancellationToken cancellationToken)
    {
        var topics = stores.DistinctBy(s => s.ChangelogTopicName).ToList();
        if (topics.Count == 0)
            return;

        var partitions = 1;
        foreach (var topic in inputTopics.Distinct())
        {
            var description = await client.Topics.DescribeAsync(topic, cancellationToken).ConfigureAwait(false);
            partitions = Math.Max(partitions, description.PartitionCount);
        }

        var existing = (await client.Topics.ListAsync(cancellationToken).ConfigureAwait(false)).Select(t => t.Name).ToHashSet();
        foreach (var store in topics.Where(s => !existing.Contains(s.ChangelogTopicName)))
        {
            var topic = client.Topics.Create(store.ChangelogTopicName).WithPartitions(partitions);
            topic = store.ChangelogConfig.CleanupPolicy switch
            {
                CleanupPolicy.Compact => topic.WithCompaction(),
                CleanupPolicy.CompactAndDelete => topic.WithConfig("cleanup.policy", "compact,delete"),
                _ => topic,
            };
            if (store.ChangelogConfig.Retention is { } retention)
                topic = topic.WithRetention(retention);

            try
            {
                await topic.ExecuteAsync(cancellationToken).ConfigureAwait(false);
                logger.LogInformation("Created changelog topic {Topic} with {Partitions} partition(s)", store.ChangelogTopicName, partitions);
            }
            catch (Exception ex) when (ex.BrokerError is not null)
            {
                // Another instance may have been faster; otherwise reading it fails, and says why.
                logger.LogDebug(ex, "Could not create changelog topic {Topic}", store.ChangelogTopicName);
            }
        }
    }

    /// <summary>
    /// Brings a store up to date with some partitions of its changelog.
    /// </summary>
    public async Task RestoreAsync(IChangelogBacked store, IReadOnlyList<int> partitions, CancellationToken cancellationToken)
    {
        // The changes of one key can be in several partitions, and the last of them counts.
        var latest = partitions.Count > 1 ? new Dictionary<byte[], long>(ByteArrayComparer.Instance) : null;
        foreach (var partition in partitions)
            await RestoreAsync(store, partition, latest, cancellationToken).ConfigureAwait(false);
        metrics.RecordStoreRestored();
    }

    private async Task RestoreAsync(
        IChangelogBacked store, int partition, Dictionary<byte[], long>? latest, CancellationToken cancellationToken)
    {
        var topic = store.ChangelogTopicName;

        // With transactions, what an instance that is gone has not committed is not in the store. The end is behind it
        // all the same: the store waits for the outcome, as the input does.
        var isolation = config.ProcessingGuarantee == ProcessingGuarantee.ExactlyOnce
            ? IsolationLevel.ReadCommitted
            : IsolationLevel.ReadUncommitted;
        var next = await client.Messaging.GetEarliestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false);
        var end = await client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false);

        var context = new StateRestoreContext
        {
            StoreName = ((IStateStore)store).Name,
            Topic = topic,
            Partition = partition,
            StartingOffset = next,
            EndingOffset = end,
        };
        config.StateRestoreListener.OnRestoreStart(context);

        while (next < end)
        {
            var result = await client.Messaging.ReceiveAsync(
                topic, partition, next, FetchMaxBytes, FetchMaxWaitMs, isolation, cancellationToken).ConfigureAwait(false);

            var restored = 0;
            foreach (var message in result.Messages)
            {
                if (message.Offset < next)
                    continue;
                next = message.Offset + 1;
                restored++;
                if (message.Key is not null && !IsOutdated(message.Key, SequenceOf(message.Headers), latest))
                    store.RestoreRecord(message.Key, message.Value);
            }

            if (result.NextOffset > next)
                next = result.NextOffset;
            else if (result.Messages.Count == 0)
                end = Math.Min(end, await client.Messaging.GetLatestOffsetAsync(topic, partition, cancellationToken).ConfigureAwait(false));

            if (restored > 0)
            {
                context.TotalRestored += restored;
                metrics.RecordRestoredRecords(restored);
                config.StateRestoreListener.OnBatchRestored(context, restored);
            }
        }

        config.StateRestoreListener.OnRestoreEnd(context, context.TotalRestored);
        logger.LogInformation("Restored store {StoreName} from {Topic}-{Partition}: {Count} change(s)",
            context.StoreName, topic, partition, context.TotalRestored);
    }

    private static bool IsOutdated(byte[] key, long sequence, Dictionary<byte[], long>? latest)
    {
        if (latest is null)
            return false;
        if (latest.TryGetValue(key, out var known) && known > sequence)
            return true;
        latest[key] = sequence;
        return false;
    }

    private static long SequenceOf(IReadOnlyDictionary<string, byte[]>? headers)
        => headers is not null && headers.TryGetValue(StreamsProducer.SequenceHeader, out var bytes) && bytes.Length == sizeof(long)
            ? BitConverter.ToInt64(bytes)
            : 0;

    private sealed class ByteArrayComparer : IEqualityComparer<byte[]>
    {
        public static readonly ByteArrayComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}
