using System.Net.WebSockets;
using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Kuestenlogik.Surgewave.Protocol.WebSocket;

/// <summary>
/// WebSocket protocol adapter that bridges browser-based WebSocket connections to Surgewave topics.
/// Provides produce (send), consume (receive), and multi-topic subscribe endpoints.
/// </summary>
public sealed class WebSocketProtocolAdapter
{
    private readonly WebSocketConfig _config;
    private readonly LogManager _logManager;
    private readonly IPayloadProducer _producer;
    private readonly ITransactionOutcomes? _outcomes;
    private readonly ILogger<WebSocketProtocolAdapter> _logger;
    private int _activeConnections;

    /// <summary>
    /// Gets the number of currently active WebSocket connections.
    /// </summary>
    public int ActiveConnections => _activeConnections;

    /// <summary>Creates the adapter over the broker's log and its produce path.</summary>
    public WebSocketProtocolAdapter(
        IOptions<WebSocketConfig> config,
        LogManager logManager,
        IPayloadProducer producer,
        ILogger<WebSocketProtocolAdapter> logger,
        ITransactionOutcomes? outcomes = null)
    {
        _outcomes = outcomes;
        _config = config.Value;
        _logManager = logManager;
        _producer = producer;
        _logger = logger;
    }

    /// <summary>
    /// Map WebSocket endpoints onto the ASP.NET Core routing pipeline.
    /// </summary>
    public void MapEndpoints(IEndpointRouteBuilder endpoints)
    {
        var basePath = _config.Path.TrimEnd('/');

        // Opened with a GET as every WebSocket is, and yet it writes.
        endpoints.Map($"{basePath}/produce/{{topic}}", HandleProduceAsync)
            .WithMetadata(new ActsAs(HttpMethods.Post), new ChangesTakeRole(SurgewaveRoles.Clients, SurgewaveRoles.Topics));
        endpoints.Map($"{basePath}/consume/{{topic}}", HandleConsumeAsync);
        endpoints.Map($"{basePath}/subscribe", HandleSubscribeAsync);

        _logger.LogInformation("WebSocket protocol adapter mapped at {BasePath}/produce/{{topic}}, {BasePath}/consume/{{topic}}, {BasePath}/subscribe",
            basePath, basePath, basePath);
    }

    private async Task HandleProduceAsync(HttpContext context)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebSocket connection required").ConfigureAwait(false);
            return;
        }

        if (_activeConnections >= _config.MaxConnections)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Maximum WebSocket connections reached").ConfigureAwait(false);
            return;
        }

        var topic = context.GetRouteValue("topic")?.ToString();
        if (string.IsNullOrEmpty(topic))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("Topic name is required").ConfigureAwait(false);
            return;
        }

        using var ws = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);
        Interlocked.Increment(ref _activeConnections);

        try
        {
            await ProduceLoopAsync(ws, topic, context.RequestAborted).ConfigureAwait(false);
            await AnswerCloseAsync(ws, context.RequestAborted).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _activeConnections);
        }
    }

    private async Task ProduceLoopAsync(System.Net.WebSockets.WebSocket ws, string topic, CancellationToken cancellationToken)
    {
        var buffer = new byte[_config.MaxMessageSizeBytes];
        using var sender = new WebSocketSender(ws, cancellationToken);

        while (ws.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
        {
            var result = await ws.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false);

            if (result.MessageType == WebSocketMessageType.Close)
                break;

            if (result.MessageType != WebSocketMessageType.Text)
                continue;

            try
            {
                var json = buffer.AsSpan(0, result.Count);
                var message = WebSocketMessageSerializer.DeserializeProduceMessage(json);

                if (message?.Value is null)
                {
                    await sender.SendErrorAsync("invalid_request", "Message value is required").ConfigureAwait(false);
                    continue;
                }

                // The value and the key of one record (#333): the value was handed to the log as if it were a record
                // batch, and the key was dropped.
                var valueBytes = Encoding.UTF8.GetBytes(message.Value.ToString() ?? "");
                var keyBytes = string.IsNullOrEmpty(message.Key) ? [] : Encoding.UTF8.GetBytes(message.Key);
                var produced = await _producer.ProduceAsync(
                    new PayloadRecord
                    {
                        Topic = topic,
                        Key = keyBytes,
                        Value = valueBytes,
                        Headers = RecordHeaders.EncodeText(message.Headers),
                    },
                    cancellationToken).ConfigureAwait(false);
                if (!produced.IsAppended)
                {
                    await sender.SendErrorAsync(ErrorCodeOf(produced.Status), produced.Describe(topic)).ConfigureAwait(false);
                    continue;
                }

                _logger.LogDebug("WebSocket PRODUCE to {Topic}: {Bytes} bytes", topic, valueBytes.Length);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error processing WebSocket produce message for topic {Topic}", topic);
                await sender.SendErrorAsync("internal_error", ex.Message).ConfigureAwait(false);
            }
        }
    }

    private static string ErrorCodeOf(PayloadProduceStatus status) => status switch
    {
        PayloadProduceStatus.UnknownTopic => "unknown_topic",
        PayloadProduceStatus.NotLeader => "not_leader",
        PayloadProduceStatus.InvalidRecord => "invalid_record",
        PayloadProduceStatus.TooLarge => "message_too_large",
        PayloadProduceStatus.ReadOnlyTopic => "read_only_topic",
        _ => "internal_error",
    };

    private async Task HandleConsumeAsync(HttpContext context)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebSocket connection required").ConfigureAwait(false);
            return;
        }

        if (_activeConnections >= _config.MaxConnections)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Maximum WebSocket connections reached").ConfigureAwait(false);
            return;
        }

        var topic = context.GetRouteValue("topic")?.ToString();
        if (string.IsNullOrEmpty(topic))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("Topic name is required").ConfigureAwait(false);
            return;
        }

        using var ws = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);
        Interlocked.Increment(ref _activeConnections);

        try
        {
            await ConsumeLoopAsync(ws, topic, context.RequestAborted).ConfigureAwait(false);
            await AnswerCloseAsync(ws, context.RequestAborted).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _activeConnections);
        }
    }

    private async Task ConsumeLoopAsync(System.Net.WebSockets.WebSocket ws, string topic, CancellationToken cancellationToken)
    {
        using var sender = new WebSocketSender(ws, cancellationToken);
        using var ends = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var following = FollowAsync(ws, sender, topic, static log => log.HighWatermark, ends.Token);
        // That the client closes is told by a read alone, and the topic may have nothing more to send for long.
        var closing = ReadUntilClosedAsync(ws, ends.Token);
        await Task.WhenAny(following, closing).ConfigureAwait(false);
        await ends.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(following, closing).ConfigureAwait(false);
    }

    // What a client that only consumes sends is passed over.
    private static async Task ReadUntilClosedAsync(System.Net.WebSockets.WebSocket ws, CancellationToken cancellationToken)
    {
        // Not on the caller, which has a second loop to wait for.
        await Task.Yield();
        var buffer = new byte[1024];
        try
        {
            while (ws.State == WebSocketState.Open
                && (await ws.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false)).MessageType != WebSocketMessageType.Close)
            {
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or WebSocketException)
        {
            // The client is gone, or the topic could not be read any more.
        }
    }

    // A client that closes waits for the answer to it.
    private static async Task AnswerCloseAsync(System.Net.WebSockets.WebSocket ws, CancellationToken cancellationToken)
    {
        if (ws.State != WebSocketState.CloseReceived)
            return;
        try
        {
            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, statusDescription: null, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or WebSocketException)
        {
            // It did not wait.
        }
    }

    // Sends the client the records of every partition of a topic as they come, until it is gone.
    private async Task FollowAsync(
        System.Net.WebSockets.WebSocket ws, WebSocketSender sender, string topic, Func<IPartitionLog, long> startAt, CancellationToken cancellationToken)
    {
        // Where the client starts is settled before the first wait: what is produced from here on, it gets.
        var reader = new TopicReader(_logManager, topic, startAt, _outcomes);
        await Task.Yield();
        try
        {
            while (ws.State == WebSocketState.Open)
            {
                var (partition, records) = await reader.ReadAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
                foreach (var record in records)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await sender.SendRecordAsync(topic, partition, record).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or WebSocketException)
        {
            // The client is gone, or does not want the topic any more.
            _logger.LogDebug(ex, "WebSocket client follows {Topic} no more", topic);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error in WebSocket consume loop for topic {Topic}", topic);
            try { await sender.SendErrorAsync("internal_error", ex.Message).ConfigureAwait(false); }
            catch (Exception unsent) when (unsent is OperationCanceledException or WebSocketException) { _logger.LogDebug(unsent, "WebSocket client is gone"); }
        }
    }

    private async Task HandleSubscribeAsync(HttpContext context)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebSocket connection required").ConfigureAwait(false);
            return;
        }

        if (_activeConnections >= _config.MaxConnections)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Maximum WebSocket connections reached").ConfigureAwait(false);
            return;
        }

        using var ws = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);
        Interlocked.Increment(ref _activeConnections);

        try
        {
            await SubscribeLoopAsync(ws, context.RequestAborted).ConfigureAwait(false);
            await AnswerCloseAsync(ws, context.RequestAborted).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _activeConnections);
        }
    }

    private async Task SubscribeLoopAsync(System.Net.WebSockets.WebSocket ws, CancellationToken cancellationToken)
    {
        using var sender = new WebSocketSender(ws, cancellationToken);
        var subscriptions = new Dictionary<string, Subscription>(StringComparer.Ordinal);
        var buffer = new byte[_config.MaxMessageSizeBytes];

        try
        {
            while (ws.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
            {
                var result = await ws.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false);

                if (result.MessageType == WebSocketMessageType.Close)
                    break;

                if (result.MessageType != WebSocketMessageType.Text)
                    continue;

                var json = buffer.AsSpan(0, result.Count);
                var subMsg = WebSocketMessageSerializer.DeserializeSubscribeMessage(json);

                if (subMsg is null)
                {
                    await sender.SendErrorAsync("invalid_request", "Invalid subscribe message format").ConfigureAwait(false);
                    continue;
                }

                if (string.Equals(subMsg.Action, "subscribe", StringComparison.OrdinalIgnoreCase))
                {
                    foreach (var topic in subMsg.Topics.Where(t => !string.IsNullOrEmpty(t)))
                    {
                        // Subscribed again, the topic starts where the new request says.
                        await EndAsync(topic).ConfigureAwait(false);
                        var offsets = subMsg.Offsets;
                        subscriptions[topic] = new Subscription(
                            ends => FollowAsync(ws, sender, topic, log => StartOffsetOf(log, offsets), ends), cancellationToken);
                        _logger.LogDebug("WebSocket client subscribed to {Topic}", topic);
                    }
                }
                else if (string.Equals(subMsg.Action, "unsubscribe", StringComparison.OrdinalIgnoreCase))
                {
                    foreach (var topic in subMsg.Topics)
                    {
                        await EndAsync(topic).ConfigureAwait(false);
                        _logger.LogDebug("WebSocket client unsubscribed from {Topic}", topic);
                    }
                }
                else
                {
                    await sender.SendErrorAsync("invalid_request", $"Unknown action: {subMsg.Action}").ConfigureAwait(false);
                }
            }
        }
        finally
        {
            foreach (var topic in subscriptions.Keys.ToList())
                await EndAsync(topic).ConfigureAwait(false);
        }

        async Task EndAsync(string topic)
        {
            if (subscriptions.Remove(topic, out var subscription))
                await subscription.DisposeAsync().ConfigureAwait(false);
        }
    }

    // One topic a client follows; disposed, it is followed no more.
    private sealed class Subscription : IAsyncDisposable
    {
        private readonly CancellationTokenSource _ends;
        private readonly Task _following;

        public Subscription(Func<CancellationToken, Task> follow, CancellationToken clientGone)
        {
            _ends = CancellationTokenSource.CreateLinkedTokenSource(clientGone);
            _following = follow(_ends.Token);
        }

        public async ValueTask DisposeAsync()
        {
            await _ends.CancelAsync().ConfigureAwait(false);
            await _following.ConfigureAwait(false);
            _ends.Dispose();
        }
    }

    // The offset of the partition, or the one of its topic; the latest where the client gave neither.
    private static long StartOffsetOf(IPartitionLog log, Dictionary<string, long>? offsets)
    {
        var (topic, partition) = (log.TopicPartition.Topic, log.TopicPartition.Partition);
        var requested = -1L;
        if (offsets is not null && !offsets.TryGetValue($"{topic}:{partition}", out requested))
            requested = offsets.GetValueOrDefault(topic, -1L);
        return requested switch
        {
            -1 => log.HighWatermark,
            -2 => 0,
            _ => requested,
        };
    }
}
