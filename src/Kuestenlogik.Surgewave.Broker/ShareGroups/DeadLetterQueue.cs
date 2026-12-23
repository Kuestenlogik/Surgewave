using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Broker.ShareGroups;

/// <summary>
/// Writes the records a share group gives up — rejected by a member, or delivered as often as the group allows — to the
/// group's dead letter topic (KIP-1191, #193): one record for each, with where it came from and why in its headers, and
/// its key and value when the group wants them copied.
/// </summary>
/// <remarks>
/// The rules are Kafka's: the topic takes dead letters only with <see cref="TopicEnableConfig"/>, its name begins with
/// the broker's prefix, a missing one is created only where the broker allows it, and a source partition's letters go to
/// the partition of its number, modulo the topic's partitions. An append that fails is tried again a few times, the wait
/// doubling; after that, or where the topic cannot take them, the letters are logged and lost.
/// </remarks>
internal sealed partial class DeadLetterQueue(LogManager logManager, ShareGroupDefaults defaults, TimeProvider time, ILogger logger)
{
    /// <summary>The topic config that lets a topic take share groups' dead letters.</summary>
    public const string TopicEnableConfig = "errors.deadletterqueue.group.enable";

    private const int Attempts = 5;
    private const int ReadBytes = 1024 * 1024;
    private static readonly TimeSpan FirstBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(30);

    private readonly RecordBatchSerializer _serializer = new(NullLogger<RecordBatchSerializer>.Instance);
    private IPartitionLeadership? _leadership;
    private IDeadLetterAppender _local = new LocalDeadLetterAppender(logManager);
    private IDeadLetterAppender? _remote;

    /// <summary>Who leads which partition, and how an append reaches a partition here and one led elsewhere.</summary>
    public void JoinCluster(IPartitionLeadership leadership, IDeadLetterAppender local, IDeadLetterAppender remote) =>
        (_leadership, _local, _remote) = (leadership, local, remote);

    /// <summary>Whether the topic exists and takes dead letters.</summary>
    public static bool TakesDeadLetters(TopicMetadata? topic) =>
        topic is not null && topic.Config.TryGetValue(TopicEnableConfig, out var enabled) && bool.TryParse(enabled, out var on) && on;

    /// <summary>
    /// Writes the letters of a source partition to <paramref name="topic"/>; false when some could not be written, which
    /// is logged with why.
    /// </summary>
    public async Task<bool> WriteAsync(
        string groupId, TopicPartition source, DeadLetters letters, string? topic, bool copyRecords, CancellationToken cancellationToken)
    {
        var next = letters.FirstOffset;
        while (next <= letters.LastOffset)
        {
            // Read once a round, so a retry does not read the records again.
            var (records, readThrough) = copyRecords
                ? await ReadAsync(source, next, letters.LastOffset, cancellationToken).ConfigureAwait(false)
                : ([], letters.LastOffset);
            while (next <= readThrough)
            {
                if (await AppendAsync(groupId, source, letters, topic, records, next, readThrough, cancellationToken).ConfigureAwait(false) is not { } written)
                    return false;
                next = written + 1;
            }
        }
        LogWritten(groupId, source.Topic, source.Partition, letters.FirstOffset, letters.LastOffset, topic);
        return true;
    }

    // One batch of letters from `next` on, retried; the last offset it holds, null when it could not be written.
    private async Task<long?> AppendAsync(
        string groupId, TopicPartition source, DeadLetters letters, string? topic, Dictionary<long, Message> records,
        long next, long through, CancellationToken cancellationToken)
    {
        var backoff = FirstBackoff;
        for (var attempt = 1; ; attempt++)
        {
            // Asked each time: the topic, its config and its leaders may have changed since.
            var (target, refusal, retriable) = await TargetAsync(topic, cancellationToken).ConfigureAwait(false);
            if (target is not null)
            {
                var partition = new TopicPartition { Topic = target.Name, Partition = source.Partition % target.PartitionCount };
                var (batch, last) = BatchOf(groupId, source, letters, records, next, through, logManager.MaxMessageBytesOf(target));
                var appender = _leadership?.IsNotLedHere(partition) == true ? _remote ?? _local : _local;
                var status = await appender.AppendAsync(partition, batch, cancellationToken).ConfigureAwait(false);
                if (status == ClusterRpcStatus.None)
                    return last;
                (refusal, retriable) = ($"the append to {partition} was answered with {status}", true);
            }

            if (!retriable || attempt == Attempts)
            {
                LogLost(groupId, source.Topic, source.Partition, next, letters.LastOffset, topic, refusal);
                return null;
            }
            await Task.Delay(backoff, time, cancellationToken).ConfigureAwait(false);
            backoff = backoff * 2 < MaxBackoff ? backoff * 2 : MaxBackoff;
        }
    }

    // The dead letter topic, created where the broker allows it; or why it takes no letters, and whether that may pass.
    private async Task<(TopicMetadata? Topic, string? Refusal, bool Retriable)> TargetAsync(string? name, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(name))
            return (null, "the group has no dead letter topic", false);
        var topic = logManager.KnownTopic(name);
        if (topic is null && !defaults.DeadLetterAutoCreateTopics)
            return (null, "the topic does not exist, and the broker creates none", false);
        if (name.StartsWith("__", StringComparison.Ordinal))
            return (null, "the topic's name begins with __", false);
        if (!name.StartsWith(defaults.DeadLetterTopicPrefix, StringComparison.Ordinal))
            return (null, $"the topic's name does not begin with {defaults.DeadLetterTopicPrefix}", false);
        if (topic is null)
        {
            try
            {
                topic = await logManager.CreateTopicAsync(name, defaults.DeadLetterTopicPartitions, defaults.DeadLetterTopicReplicationFactor,
                    new Dictionary<string, string> { [TopicEnableConfig] = "true", ["message.timestamp.type"] = "CreateTime" },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not (OperationCanceledException or ObjectDisposedException))
            {
                return (null, $"the topic could not be created: {ex.Message}", true);
            }
        }
        if (!TakesDeadLetters(topic))
            return (null, $"the topic does not have {TopicEnableConfig}", false);
        // A letter has no key of its own, and compaction has no place for a record without one.
        if (CompactedTopicKeys.AreRequiredBy(topic))
            return (null, "the topic is compacted", false);
        return (topic, null, false);
    }

    // The records of the source log from `first` on, by offset, as far as one read goes; how far that is.
    private async Task<(Dictionary<long, Message> Records, long Through)> ReadAsync(
        TopicPartition source, long first, long last, CancellationToken cancellationToken)
    {
        if (logManager.GetLog(source) is not { } log)
            return ([], last);
        var batches = await log.ReadReplicatedBatchesAsync(first, ReadBytes, cancellationToken).ConfigureAwait(false);
        // Nothing to read, the records are gone: the letters go without them.
        var through = batches.Count == 0 ? last : Math.Clamp(LogRecords.NextOffset(batches, first) - 1, first, last);
        return (LogRecords.From(batches, first).Where(r => r.Offset <= through).ToDictionary(r => r.Offset), through);
    }

    // The letters from `next` on that fit into a batch of the size the topic takes; at least one. A record that is too
    // large with its key and value goes without them, so where it came from is not lost.
    private (byte[] Batch, long LastOffset) BatchOf(
        string groupId, TopicPartition source, DeadLetters letters, Dictionary<long, Message> records, long next, long through, long maxBytes)
    {
        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var batch = new List<Message>();
        long size = 0;
        var offset = next;
        for (; offset <= through; offset++)
        {
            var headers = HeadersOf(groupId, source, offset, letters);
            var letter = new Message
            {
                Offset = batch.Count,
                Timestamp = now,
                Key = records.TryGetValue(offset, out var record) ? record.Key : ReadOnlyMemory<byte>.Empty,
                Value = record.Value,
                Headers = headers,
            };
            size += MessageSizeLimit.SizeOf(letter.Key.Length + letter.Value.Length + headers.Length);
            if (size > maxBytes)
            {
                if (batch.Count > 0)
                    break;
                letter = letter with { Key = ReadOnlyMemory<byte>.Empty, Value = ReadOnlyMemory<byte>.Empty };
                size = MessageSizeLimit.SizeOf(headers.Length);
            }
            batch.Add(letter);
        }
        return (_serializer.SerializeMessages(batch), offset - 1);
    }

    // KIP-1191's headers, their values as text, in the native header block the serializer takes.
    private static byte[] HeadersOf(string groupId, TopicPartition source, long offset, DeadLetters letters)
    {
        (string Name, string Value)[] headers =
        [
            ("__dlq.errors.topic", source.Topic),
            ("__dlq.errors.partition", source.Partition.ToString(CultureInfo.InvariantCulture)),
            ("__dlq.errors.offset", offset.ToString(CultureInfo.InvariantCulture)),
            ("__dlq.errors.group", groupId),
            ("__dlq.errors.delivery.count", letters.DeliveryCount.ToString(CultureInfo.InvariantCulture)),
            ("__dlq.errors.message", letters.Rejected ? "Offset rejected by client." : "Offset delivery count exceeded the threshold."),
        ];
        var block = new byte[4 + headers.Sum(h => 8 + Encoding.UTF8.GetByteCount(h.Name) + Encoding.UTF8.GetByteCount(h.Value))];
        BinaryPrimitives.WriteInt32BigEndian(block, headers.Length);
        var at = 4;
        foreach (var (name, value) in headers)
        {
            foreach (var text in (ReadOnlySpan<string>)[name, value])
            {
                var length = Encoding.UTF8.GetBytes(text, block.AsSpan(at + 4));
                BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(at), length);
                at += 4 + length;
            }
        }
        return block;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "ShareGroup {GroupId}: wrote {Topic}-{Partition} offsets {First} to {Last} to dead letter topic {DeadLetterTopic}")]
    private partial void LogWritten(string groupId, string topic, int partition, long first, long last, string? deadLetterTopic);

    [LoggerMessage(Level = LogLevel.Error, Message = "ShareGroup {GroupId}: {Topic}-{Partition} offsets {First} to {Last} were not written to dead letter topic {DeadLetterTopic}: {Reason}")]
    private partial void LogLost(string groupId, string topic, int partition, long first, long last, string? deadLetterTopic, string? reason);
}

/// <summary>Consecutive records a share group gave up, for one reason after one number of deliveries.</summary>
internal readonly record struct DeadLetters(long FirstOffset, long LastOffset, short DeliveryCount, bool Rejected);
