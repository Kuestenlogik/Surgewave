using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Plugins;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// REST API endpoints for browsing messages in topics/partitions.
/// </summary>
public static class MessageBrowserRestApi
{
    /// <summary>Maps the endpoints that read the messages of a topic and send new ones.</summary>
    public static IEndpointRouteBuilder MapMessageBrowser(this IEndpointRouteBuilder app, LogManager logManager, IPayloadProducer producer)
    {
        var group = app.MapGroup("/admin/messages")
            .WithTags("Message Browser")
            .WithMetadata(new ChangesTakeRole(SurgewaveRoles.Clients, SurgewaveRoles.Topics));

        group.MapGet("/{topic}/{partition}", (string topic, int partition, long? offset, int? limit) =>
            GetMessages(logManager, topic, partition, offset ?? 0, limit ?? 20))
            .WithName("GetMessages")
            .WithSummary("Get messages from a topic partition")
            .Produces<MessagesResponse>();

        group.MapGet("/{topic}/{partition}/{offset}", (string topic, int partition, long offset) =>
            GetSingleMessage(logManager, topic, partition, offset))
            .WithName("GetSingleMessage")
            .WithSummary("Get a single message by offset")
            .Produces<MessageResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapGet("/{topic}/{partition}/download/{offset}", (string topic, int partition, long offset) =>
            DownloadMessage(logManager, topic, partition, offset))
            .WithName("DownloadMessage")
            .WithSummary("Download a message value as binary")
            .Produces(StatusCodes.Status200OK, contentType: "application/octet-stream")
            .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapPost("/{topic}", (string topic, ProduceMessageRequest request, CancellationToken ct) =>
            ProduceMessage(logManager, producer, topic, request, ct))
            .WithName("ProduceMessage")
            .WithSummary("Produce a single message to a topic")
            .Produces<ProduceResultResponse>()
            .ProducesProblem(StatusCodes.Status500InternalServerError);

        group.MapPost("/{topic}/batch", (string topic, List<ProduceMessageRequest> requests, CancellationToken ct) =>
            ProduceBatch(logManager, producer, topic, requests, ct))
            .WithName("ProduceMessageBatch")
            .WithSummary("Produce a batch of messages to a topic")
            .Produces<List<ProduceResultResponse>>()
            .ProducesProblem(StatusCodes.Status500InternalServerError);

        group.MapGet("/{topic}/{partition}/offset-for-timestamp", (string topic, int partition, long timestamp) =>
            GetOffsetForTimestamp(logManager, topic, partition, timestamp))
            .WithName("GetOffsetForTimestamp")
            .WithSummary("Find the first offset at or after a unix-ms timestamp")
            .Produces<OffsetForTimestampResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound);

        return app;
    }

    private static async Task<IResult> ProduceMessage(
        LogManager logManager,
        IPayloadProducer producer,
        string topic,
        ProduceMessageRequest request,
        CancellationToken ct)
    {
        try
        {
            if (RefusalFor(logManager, topic, [request]) is { } refusal)
                return refusal;

            var produced = await ProduceSingleAsync(logManager, producer, topic, request, ct);
            return produced.IsAppended ? Results.Ok(ResultOf(topic, produced)) : RefusalOf(topic, produced);
        }
        catch (Exception ex)
        {
            return Results.Problem($"Failed to produce message: {ex.Message}");
        }
    }

    private static async Task<IResult> ProduceBatch(
        LogManager logManager,
        IPayloadProducer producer,
        string topic,
        List<ProduceMessageRequest> requests,
        CancellationToken ct)
    {
        try
        {
            // Asked for all of them before the first is appended: a batch is taken or refused as one.
            if (RefusalFor(logManager, topic, requests) is { } refusal)
                return refusal;

            var results = new List<ProduceResultResponse>(requests.Count);
            foreach (var request in requests)
            {
                var produced = await ProduceSingleAsync(logManager, producer, topic, request, ct);
                if (!produced.IsAppended)
                    return RefusalOf(topic, produced);
                results.Add(ResultOf(topic, produced));
            }
            return Results.Ok(results);
        }
        catch (Exception ex)
        {
            return Results.Problem($"Failed to produce batch: {ex.Message}");
        }
    }

    // A compacted topic takes no record without a key (#329): 400, with the record's place in the request. The
    // batch is written here and not by the client, whose batch the Kafka path checks (#323).
    private static IResult? RefusalFor(LogManager logManager, string topic, IReadOnlyList<ProduceMessageRequest> requests)
    {
        foreach (var request in requests)
        {
            var size = (long)Encoding.UTF8.GetByteCount(request.Key ?? "") + Encoding.UTF8.GetByteCount(request.Value ?? "")
                + RecordHeaders.EncodeText(request.Headers).Length;
            if (logManager.RefusalForSize(topic, size) is { } tooLarge)
                return Results.Problem(detail: tooLarge, statusCode: StatusCodes.Status413PayloadTooLarge, title: "Message too large");
        }

        if (!CompactedTopicKeys.AreRequiredBy(logManager.KnownTopic(topic)))
            return null;

        for (var i = 0; i < requests.Count; i++)
        {
            if (string.IsNullOrEmpty(requests[i].Key))
            {
                return Results.Problem(
                    detail: $"{CompactedTopicKeys.Refusal}: record {i} of {topic}",
                    statusCode: StatusCodes.Status400BadRequest,
                    title: "Invalid record");
            }
        }

        return null;
    }

    // To the leader of the partition, whichever broker is asked (#335). The key chooses the partition as a Kafka
    // producer's does; records without one are spread.
    private static ValueTask<PayloadProduceResult> ProduceSingleAsync(
        LogManager logManager, IPayloadProducer producer, string topic, ProduceMessageRequest request, CancellationToken ct)
    {
        var partition = request.Partition is >= 0 ? request.Partition : null;
        if (partition is null && string.IsNullOrEmpty(request.Key) && logManager.KnownTopic(topic) is { PartitionCount: > 1 } known)
            partition = Random.Shared.Next(known.PartitionCount);

        return producer.ProduceAsync(
            new PayloadRecord
            {
                Topic = topic,
                Partition = partition,
                Key = Encoding.UTF8.GetBytes(request.Key ?? ""),
                Value = Encoding.UTF8.GetBytes(request.Value ?? ""),
                Headers = RecordHeaders.EncodeText(request.Headers),
            },
            ct);
    }

    private static ProduceResultResponse ResultOf(string topic, PayloadProduceResult produced) =>
        new(topic, produced.Partition, produced.Offset, DateTimeOffset.FromUnixTimeMilliseconds(produced.Timestamp));

    private static IResult RefusalOf(string topic, PayloadProduceResult produced)
    {
        var (status, title) = produced.Status switch
        {
            PayloadProduceStatus.UnknownTopic => (StatusCodes.Status404NotFound, "Topic not found"),
            PayloadProduceStatus.UnknownPartition => (StatusCodes.Status404NotFound, "Partition not found"),
            PayloadProduceStatus.InvalidRecord => (StatusCodes.Status400BadRequest, "Invalid record"),
            PayloadProduceStatus.TooLarge => (StatusCodes.Status413PayloadTooLarge, "Message too large"),
            PayloadProduceStatus.ReadOnlyTopic => (StatusCodes.Status409Conflict, "Mirror topic is read-only"),
            // The leader may be back, or another one elected, by the next request.
            _ => (StatusCodes.Status503ServiceUnavailable, "Partition leader not available"),
        };
        return Results.Problem(detail: produced.Describe(topic), statusCode: status, title: title);
    }

    private static IResult GetOffsetForTimestamp(LogManager logManager, string topic, int partition, long timestamp)
    {
        var log = logManager.GetLog(new TopicPartition { Topic = topic, Partition = partition });
        if (log is null)
        {
            return Results.NotFound(new { message = $"Partition {topic}-{partition} not found" });
        }

        // A timestamp after the last message → the high watermark, so the UI jumps to the end of the log.
        var offset = log.FindOffsetByTimestamp(timestamp) ?? log.HighWatermark;
        return Results.Ok(new OffsetForTimestampResponse(topic, partition, timestamp, offset));
    }

    private static async Task<IResult> GetMessages(
        LogManager logManager,
        string topic,
        int partition,
        long offset,
        int limit)
    {
        var tp = new TopicPartition { Topic = topic, Partition = partition };

        try
        {
            var batches = await logManager.ReadBatchesAsync(tp, offset, maxBytes: 1024 * 1024);
            var messages = new List<MessageResponse>();

            foreach (var batchBytes in batches)
            {
                var records = ParseRecordBatch(batchBytes, topic, partition);
                messages.AddRange(records);

                if (messages.Count >= limit)
                    break;
            }

            // Get partition info from the log
            var log = logManager.GetLog(tp);
            var highWatermark = log?.HighWatermark ?? 0;
            var logStartOffset = log?.LogStartOffset ?? 0;

            return Results.Ok(new MessagesResponse(
                Topic: topic,
                Partition: partition,
                Offset: offset,
                HighWatermark: highWatermark,
                LogStartOffset: logStartOffset,
                Messages: messages.Take(limit).ToList()));
        }
        catch (Exception ex)
        {
            return Results.Problem($"Failed to read messages: {ex.Message}");
        }
    }

    private static async Task<IResult> GetSingleMessage(
        LogManager logManager,
        string topic,
        int partition,
        long offset)
    {
        var tp = new TopicPartition { Topic = topic, Partition = partition };

        try
        {
            var batches = await logManager.ReadBatchesAsync(tp, offset, maxBytes: 64 * 1024);

            foreach (var batchBytes in batches)
            {
                var records = ParseRecordBatch(batchBytes, topic, partition);
                var message = records.FirstOrDefault(r => r.Offset == offset);
                if (message != null)
                {
                    return Results.Ok(message);
                }
            }

            return Results.NotFound(new { message = $"Message at offset {offset} not found" });
        }
        catch (Exception ex)
        {
            return Results.Problem($"Failed to read message: {ex.Message}");
        }
    }

    private static async Task<IResult> DownloadMessage(
        LogManager logManager,
        string topic,
        int partition,
        long offset)
    {
        var tp = new TopicPartition { Topic = topic, Partition = partition };

        try
        {
            var batches = await logManager.ReadBatchesAsync(tp, offset, maxBytes: 64 * 1024);

            foreach (var batchBytes in batches)
            {
                var records = ParseRecordBatch(batchBytes, topic, partition);
                var message = records.FirstOrDefault(r => r.Offset == offset);
                if (message != null)
                {
                    var valueBytes = message.ValueBase64 != null
                        ? Convert.FromBase64String(message.ValueBase64)
                        : Encoding.UTF8.GetBytes(message.Value ?? "");

                    return Results.File(
                        valueBytes,
                        contentType: "application/octet-stream",
                        fileDownloadName: $"{topic}-{partition}-{offset}.bin");
                }
            }

            return Results.NotFound(new { message = $"Message at offset {offset} not found" });
        }
        catch (Exception ex)
        {
            return Results.Problem($"Failed to read message: {ex.Message}");
        }
    }

    private static List<MessageResponse> ParseRecordBatch(byte[] batchBytes, string topic, int partition)
    {
        var messages = new List<MessageResponse>();
        var parsed = RecordBatchBrowser.Parse(batchBytes);

        if (parsed.DecompressionFailed)
        {
            // Honest placeholder: the batch exists but its payload cannot be decoded.
            messages.Add(new MessageResponse(
                Offset: parsed.BaseOffset,
                Timestamp: DateTimeOffset.FromUnixTimeMilliseconds(parsed.FirstTimestampMs),
                Key: null,
                Value: $"[Compressed batch ({CompressionCodec.GetCompressionName(parsed.CompressionType)}) " +
                       $"with {parsed.HeaderRecordCount} records — decompression failed]",
                ValueBase64: null,
                Headers: new Dictionary<string, string>(),
                IsCompressed: true,
                ValueSizeBytes: batchBytes.Length));
            return messages;
        }

        foreach (var record in parsed.Records)
        {
            string? value = null;
            string? valueBase64 = null;
            if (record.Value is { Length: > 0 })
            {
                // Try to decode as UTF-8, fallback to Base64
                if (IsValidUtf8(record.Value))
                {
                    value = Encoding.UTF8.GetString(record.Value);
                }
                else
                {
                    valueBase64 = Convert.ToBase64String(record.Value);
                    value = $"[Binary data: {record.Value.Length} bytes]";
                }
            }

            messages.Add(new MessageResponse(
                Offset: record.Offset,
                Timestamp: DateTimeOffset.FromUnixTimeMilliseconds(record.TimestampMs),
                Key: record.Key is { Length: > 0 } ? Encoding.UTF8.GetString(record.Key) : null,
                Value: value,
                ValueBase64: valueBase64,
                Headers: record.Headers,
                IsCompressed: parsed.IsCompressed,
                ValueSizeBytes: record.Value?.Length ?? 0));
        }

        return messages;
    }

    private static bool IsValidUtf8(byte[] bytes)
    {
        try
        {
            // Check for common binary patterns
            foreach (var b in bytes)
            {
                if (b == 0) return false; // Null byte
            }
            Encoding.UTF8.GetString(bytes);
            return true;
        }
        catch
        {
            return false;
        }
    }
}

/// <summary>
/// Response containing messages from a partition.
/// </summary>
public sealed record MessagesResponse(
    string Topic,
    int Partition,
    long Offset,
    long HighWatermark,
    long LogStartOffset,
    IReadOnlyList<MessageResponse> Messages);

/// <summary>
/// Response representing a single message.
/// </summary>
public sealed record MessageResponse(
    long Offset,
    DateTimeOffset Timestamp,
    string? Key,
    string? Value,
    string? ValueBase64,
    IReadOnlyDictionary<string, string> Headers,
    bool IsCompressed,
    int ValueSizeBytes);

/// <summary>
/// Request to produce a message. Partition null or -1 selects a partition
/// automatically (keyed hash, otherwise random).
/// </summary>
public sealed record ProduceMessageRequest(
    string? Key,
    string? Value,
    Dictionary<string, string>? Headers,
    int? Partition);

/// <summary>
/// Result of producing a single message.
/// </summary>
public sealed record ProduceResultResponse(
    string Topic,
    int Partition,
    long Offset,
    DateTimeOffset Timestamp);

/// <summary>
/// Result of an offset-for-timestamp lookup.
/// </summary>
public sealed record OffsetForTimestampResponse(
    string Topic,
    int Partition,
    long Timestamp,
    long Offset);
