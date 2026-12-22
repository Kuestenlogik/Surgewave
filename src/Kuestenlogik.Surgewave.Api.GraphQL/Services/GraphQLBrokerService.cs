using System.Text;
using Kuestenlogik.Surgewave.Api.GraphQL.Types;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Api.GraphQL.Services;

/// <summary>
/// Bridges broker internals (LogManager, RecordBatch parsing) for GraphQL resolvers.
/// </summary>
public sealed class GraphQLBrokerService : IGraphQLBrokerService
{
    private readonly LogManager _logManager;
    private readonly Func<List<Message>, byte[]> _serializeMessages;
    private readonly Func<IReadOnlyList<GroupInfoDto>>? _listGroups;
    private readonly Func<ClusterInfoDto>? _getClusterInfo;
    private readonly ILogger<GraphQLBrokerService> _logger;
    private readonly IPartitionViews? _partitions;

    /// <summary>
    /// Creates a new GraphQL broker service.
    /// </summary>
    public GraphQLBrokerService(
        LogManager logManager,
        Func<List<Message>, byte[]> serializeMessages,
        Func<IReadOnlyList<GroupInfoDto>>? listGroups,
        Func<ClusterInfoDto>? getClusterInfo,
        ILogger<GraphQLBrokerService> logger,
        IPartitionViews? partitions = null)
    {
        _partitions = partitions;
        _logManager = logManager;
        _serializeMessages = serializeMessages;
        _listGroups = listGroups;
        _getClusterInfo = getClusterInfo;
        _logger = logger;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TopicType>> GetTopicsAsync(CancellationToken cancellationToken = default)
    {
        var topics = _logManager.KnownTopics();
        var result = new List<TopicType>();
        // What a partition holds is what its leader has of it (#299): this broker may have no copy.
        var atOtherLeaders = _partitions is null ? null : await _partitions.OffsetsOfOtherLeadersAsync(topics, cancellationToken);

        foreach (var topic in topics)
        {
            long messageCount = 0;
            for (var p = 0; p < topic.PartitionCount; p++)
            {
                var tp = new TopicPartition { Topic = topic.Name, Partition = p };
                if (atOtherLeaders is not null && atOtherLeaders.TryGetValue(tp, out var told))
                {
                    messageCount += told.HighWatermark - told.LogStartOffset;
                }
                else if (_logManager.GetLog(tp) is { } log)
                {
                    messageCount += log.HighWatermark - log.LogStartOffset;
                }
            }

            result.Add(new TopicType
            {
                Name = topic.Name,
                PartitionCount = topic.PartitionCount,
                ReplicationFactor = topic.ReplicationFactor,
                MessageCount = messageCount,
                IsMirror = topic.IsMirror,
                IsReadOnly = topic.IsReadOnly,
                CreatedAt = new DateTimeOffset(topic.CreatedAt, TimeSpan.Zero),
            });
        }

        return result;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<MessageType>> GetMessagesAsync(
        string topic,
        int? partition = null,
        long? offset = null,
        int limit = 10,
        CancellationToken cancellationToken = default)
    {
        var messages = new List<MessageType>();
        var startPartition = partition ?? 0;
        var endPartition = partition ?? (GetPartitionCount(topic) - 1);

        for (var p = startPartition; p <= endPartition && messages.Count < limit; p++)
        {
            var tp = new TopicPartition { Topic = topic, Partition = p };
            var startOffset = offset ?? 0;

            try
            {
                var batches = await _logManager.ReadBatchesAsync(tp, startOffset, maxBytes: 1024 * 1024, cancellationToken);

                foreach (var batchBytes in batches)
                {
                    var parsed = ParseRecordBatch(batchBytes, topic, p);
                    messages.AddRange(parsed);

                    if (messages.Count >= limit)
                        break;
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to read messages from {Topic}-{Partition} at offset {Offset}",
                    topic, p, startOffset);
            }
        }

        return messages.Take(limit).ToList();
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<ConsumerGroupType>> GetConsumerGroupsAsync(CancellationToken cancellationToken = default)
    {
        if (_listGroups is null)
        {
            return Task.FromResult<IReadOnlyList<ConsumerGroupType>>([]);
        }

        var groups = _listGroups();
        var result = groups.Select(g => new ConsumerGroupType
        {
            GroupId = g.GroupId,
            State = g.State,
            MemberCount = g.MemberCount,
            ProtocolType = g.ProtocolType,
        }).ToList();

        return Task.FromResult<IReadOnlyList<ConsumerGroupType>>(result);
    }

    /// <inheritdoc />
    public Task<ClusterInfoType> GetClusterInfoAsync(CancellationToken cancellationToken = default)
    {
        if (_getClusterInfo is not null)
        {
            var info = _getClusterInfo();
            return Task.FromResult(new ClusterInfoType
            {
                BrokerId = info.BrokerId,
                Host = info.Host,
                Port = info.Port,
                TopicCount = info.TopicCount,
                PartitionCount = info.PartitionCount,
            });
        }

        // Fallback: derive from LogManager
        var topics = _logManager.KnownTopics();
        var totalPartitions = topics.Sum(t => t.PartitionCount);

        return Task.FromResult(new ClusterInfoType
        {
            BrokerId = 0,
            Host = "localhost",
            Port = 9092,
            TopicCount = topics.Count,
            PartitionCount = totalPartitions,
        });
    }

    /// <inheritdoc />
    public async Task<MessageType> ProduceMessageAsync(
        string topic,
        string? key,
        string value,
        int partition = 0,
        CancellationToken cancellationToken = default)
    {
        // A compacted topic takes no record without a key (#329); the batch is written here, so it is asked here.
        if (string.IsNullOrEmpty(key) && CompactedTopicKeys.AreRequiredBy(_logManager.GetTopicMetadata(topic)))
        {
            throw new HotChocolate.GraphQLException(HotChocolate.ErrorBuilder.New()
                .SetMessage($"{CompactedTopicKeys.Refusal}: {topic}")
                .SetCode("INVALID_RECORD")
                .Build());
        }

        var tp = new TopicPartition { Topic = topic, Partition = partition };
        var now = DateTimeOffset.UtcNow;
        var timestampMs = now.ToUnixTimeMilliseconds();

        var message = new Message
        {
            Offset = 0, // Will be assigned by the log
            Timestamp = timestampMs,
            Key = key is not null ? Encoding.UTF8.GetBytes(key) : ReadOnlyMemory<byte>.Empty,
            Value = Encoding.UTF8.GetBytes(value),
            Headers = ReadOnlyMemory<byte>.Empty,
        };

        if (_logManager.RefusalForSize(topic, (long)message.Key.Length + message.Value.Length) is { } tooLarge)
        {
            throw new HotChocolate.GraphQLException(HotChocolate.ErrorBuilder.New()
                .SetMessage(tooLarge)
                .SetCode("MESSAGE_TOO_LARGE")
                .Build());
        }

        var batchBytes = _serializeMessages([message]);
        var assignedOffset = await _logManager.AppendBatchAsync(tp, batchBytes, cancellationToken);

        return new MessageType
        {
            Topic = topic,
            Partition = partition,
            Offset = assignedOffset,
            Timestamp = now,
            Key = key,
            Value = value,
            Headers = null,
        };
    }

    /// <inheritdoc />
    public async Task<TopicType> CreateTopicAsync(
        string name,
        int partitions = 1,
        int replicationFactor = 1,
        CancellationToken cancellationToken = default)
    {
        var metadata = await _logManager.CreateTopicAsync(
            name, partitions, (short)replicationFactor, cancellationToken: cancellationToken);

        return new TopicType
        {
            Name = metadata.Name,
            PartitionCount = metadata.PartitionCount,
            ReplicationFactor = metadata.ReplicationFactor,
            MessageCount = 0,
            IsMirror = metadata.IsMirror,
            IsReadOnly = metadata.IsReadOnly,
            CreatedAt = new DateTimeOffset(metadata.CreatedAt, TimeSpan.Zero),
        };
    }

    private int GetPartitionCount(string topic)
    {
        var topics = _logManager.KnownTopics();
        var metadata = topics.FirstOrDefault(t =>
            string.Equals(t.Name, topic, StringComparison.Ordinal));
        return metadata?.PartitionCount ?? 1;
    }

    // ---- RecordBatch parsing (shared decoder in Core) ----

    private static List<MessageType> ParseRecordBatch(byte[] batchBytes, string topic, int partition)
    {
        var messages = new List<MessageType>();
        var parsed = RecordBatchBrowser.Parse(batchBytes);

        if (parsed.DecompressionFailed)
        {
            messages.Add(new MessageType
            {
                Topic = topic,
                Partition = partition,
                Offset = parsed.BaseOffset,
                Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(parsed.FirstTimestampMs),
                Key = null,
                Value = $"[Compressed batch ({CompressionCodec.GetCompressionName(parsed.CompressionType)}) " +
                        $"with {parsed.HeaderRecordCount} records — decompression failed]",
                Headers = null,
            });
            return messages;
        }

        foreach (var record in parsed.Records)
        {
            messages.Add(new MessageType
            {
                Topic = topic,
                Partition = partition,
                Offset = record.Offset,
                Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(record.TimestampMs),
                Key = record.Key is { Length: > 0 } ? Encoding.UTF8.GetString(record.Key) : null,
                Value = record.Value is { Length: > 0 } ? Encoding.UTF8.GetString(record.Value) : null,
                Headers = record.Headers.Count > 0 ? record.Headers : null,
            });
        }

        return messages;
    }
}

/// <summary>
/// DTO for consumer group info passed via delegate from broker.
/// </summary>
public sealed record GroupInfoDto(string GroupId, string State, int MemberCount, string? ProtocolType = null);

/// <summary>
/// DTO for cluster info passed via delegate from broker.
/// </summary>
public sealed record ClusterInfoDto(int BrokerId, string Host, int Port, int TopicCount, int PartitionCount);
