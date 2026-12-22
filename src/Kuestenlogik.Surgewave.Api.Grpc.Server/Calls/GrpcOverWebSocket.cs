using System.Buffers;
using System.Net.WebSockets;
using System.Text;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;

/// <summary>
/// The HTTP form of the calls that take a stream of messages from the client (#352), which JSON transcoding does not
/// carry: a WebSocket around the same call. Every text message is one message of the call as JSON, in both directions.
/// </summary>
public static class GrpcOverWebSocket
{
    /// <summary>What the paths begin with.</summary>
    public const string BasePath = "/v3/streams";

    // What gRPC takes as one message where nothing else is configured.
    private const int MaxMessageBytes = 4 * 1024 * 1024;

    // The reason of a Close frame has 125 bytes, two of which are its code.
    private const int MaxReasonBytes = 123;

    // Of the codes that are free to use (RFC 6455, 7.4.2): 4000 and the status of the gRPC call.
    private const int StatusBase = 4000;

    // How long a client that has closed waits for what it sent before, and one that is closed for its own Close frame.
    private static readonly TimeSpan Remaining = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Handshake = TimeSpan.FromSeconds(5);

    /// <summary>The calls with this form.</summary>
    public static IReadOnlyList<MethodDescriptor> Calls { get; } = [.. GrpcApi.Calls.Where(call => call.IsClientStreaming)];

    /// <summary>The path of <paramref name="call"/>: <c>/v3/streams/producer/produce-batch</c>.</summary>
    public static string PathOf(MethodDescriptor call)
    {
        ArgumentNullException.ThrowIfNull(call);
        return $"{BasePath}/{GrpcApi.Separate(GrpcApi.ServiceOf(call), '-')}/{GrpcApi.Separate(call.Name, '-')}";
    }

    /// <summary>Maps the calls. The host has <c>UseWebSockets</c> and <see cref="InnerGrpcCallsExtensions.AddInnerGrpcCalls"/>.</summary>
    /// <param name="endpoints">Where to map them.</param>
    /// <param name="allowedOrigins">The web origins, beside the broker's own, whose pages may open one. A browser lets
    /// any page open a WebSocket to any address and names the page alone.</param>
    public static IEndpointRouteBuilder MapGrpcOverWebSocket(this IEndpointRouteBuilder endpoints, IEnumerable<string> allowedOrigins)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var origins = allowedOrigins.Select(origin => origin.TrimEnd('/')).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var calls = endpoints.ServiceProvider.GetRequiredService<InnerGrpcCalls>();
        var stopping = endpoints.ServiceProvider.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        foreach (var call in Calls)
            endpoints.Map(PathOf(call), context => AnswerAsync(context, call, calls, origins, stopping));
        return endpoints;
    }

    private static async Task AnswerAsync(
        HttpContext context, MethodDescriptor call, InnerGrpcCalls calls, HashSet<string> origins, CancellationToken stopping)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status426UpgradeRequired;
            context.Response.Headers.Upgrade = "websocket";
            await context.Response.WriteAsJsonAsync(
                new { error = $"{call.Service.Name}.{call.Name} takes a stream of messages: open a WebSocket here." },
                context.RequestAborted).ConfigureAwait(false);
            return;
        }

        if (!IsAllowed(context.Request, origins))
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            await context.Response.WriteAsJsonAsync(
                new { error = "This origin may not open a stream. Surgewave:Security:WebSocketOrigins names those that may." },
                context.RequestAborted).ConfigureAwait(false);
            return;
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);
        using var conversation = new Conversation(socket, call, context.RequestAborted, stopping);
        await conversation.RunAsync(calls, context).ConfigureAwait(false);
    }

    private static bool IsAllowed(HttpRequest request, HashSet<string> origins)
    {
        var origin = request.Headers.Origin;
        if (origin.Count == 0)
            return true;
        return origin.Count == 1
            && (origins.Contains(origin[0] ?? "")
                || string.Equals(origin[0], $"{request.Scheme}://{request.Host}", StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>One WebSocket and the call around which it is.</summary>
    private sealed class Conversation : IDisposable
    {
        private readonly WebSocket _socket;
        private readonly MethodDescriptor _call;
        private readonly CancellationToken _stopping;

        // Ends the call. Reading from the socket is not ended with it: that would break the connection, and with it the
        // reason would not arrive.
        private readonly CancellationTokenSource _callEnds;
        private readonly CancellationTokenSource _socketEnds;
        private Status? _refused;

        public Conversation(WebSocket socket, MethodDescriptor call, CancellationToken clientGone, CancellationToken stopping)
        {
            _socket = socket;
            _call = call;
            _stopping = stopping;
            _callEnds = CancellationTokenSource.CreateLinkedTokenSource(clientGone, stopping);
            _socketEnds = CancellationTokenSource.CreateLinkedTokenSource(clientGone);
        }

        public void Dispose()
        {
            _callEnds.Dispose();
            _socketEnds.Dispose();
        }

        public async Task RunAsync(InnerGrpcCalls calls, HttpContext caller)
        {
            var made = calls.Start(caller, _call, _callEnds.Token);
            var receiving = ReceiveAsync(made);
            try
            {
                var status = await SendAsync(made).ConfigureAwait(false);
                await CloseAsync(status).ConfigureAwait(false);
                // The client answers with its own Close frame, or has sent it before.
                _socketEnds.CancelAfter(Handshake);
            }
            catch (Exception ex) when (ex is WebSocketException or OperationCanceledException)
            {
                // The client is gone.
                await _socketEnds.CancelAsync().ConfigureAwait(false);
            }
            finally
            {
                await made.DisposeAsync().ConfigureAwait(false);
                await receiving.ConfigureAwait(false);
            }
        }

        // Null where the call was ended from here.
        private async Task<Status?> SendAsync(InnerGrpcCall made)
        {
            try
            {
                while (await made.ReadAsync(_callEnds.Token).ConfigureAwait(false) is { } message)
                {
                    await _socket.SendAsync(
                        Encoding.UTF8.GetBytes(GrpcApi.Json.Format(message)), WebSocketMessageType.Text, endOfMessage: true,
                        _socketEnds.Token).ConfigureAwait(false);
                }
                return _callEnds.IsCancellationRequested ? null : made.Status;
            }
            catch (OperationCanceledException) when (_callEnds.IsCancellationRequested && !_socketEnds.IsCancellationRequested)
            {
                return null;
            }
        }

        private async Task CloseAsync(Status? status)
        {
            var (code, reason) = (_refused ?? status) switch
            {
                { StatusCode: not StatusCode.OK } failed =>
                    ((WebSocketCloseStatus)(StatusBase + (int)failed.StatusCode), $"{failed.StatusCode}: {failed.Detail}"),
                null when _stopping.IsCancellationRequested => (WebSocketCloseStatus.EndpointUnavailable, "The broker stops."),
                _ => (WebSocketCloseStatus.NormalClosure, ""),
            };
            if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                await _socket.CloseOutputAsync(code, Fit(reason), _socketEnds.Token).ConfigureAwait(false);
        }

        private async Task ReceiveAsync(InnerGrpcCall made)
        {
            var message = new ArrayBufferWriter<byte>();
            var listens = true;
            try
            {
                while (true)
                {
                    var received = await _socket.ReceiveAsync(message.GetMemory(4096), _socketEnds.Token).ConfigureAwait(false);
                    if (received.MessageType == WebSocketMessageType.Close)
                        break;
                    if (!listens)
                        continue;

                    message.Advance(received.Count);
                    if (received.MessageType != WebSocketMessageType.Text)
                        listens = await RefuseAsync("A message of the stream is JSON in a text message.").ConfigureAwait(false);
                    else if (message.WrittenCount > MaxMessageBytes)
                        listens = await RefuseAsync($"A message has at most {MaxMessageBytes} bytes.").ConfigureAwait(false);
                    else if (received.EndOfMessage)
                        listens = await TakeAsync(made, message).ConfigureAwait(false);
                }

                // Nothing more comes. What was sent is still taken, and a call that only reads has nobody to read for.
                if (listens)
                    await made.CompleteAsync().ConfigureAwait(false);
                if (GrpcApi.OnlyReads(_call))
                    await _callEnds.CancelAsync().ConfigureAwait(false);
                else
                    _callEnds.CancelAfter(Remaining);
            }
            catch (Exception ex) when (ex is WebSocketException or OperationCanceledException)
            {
                // The client is gone without a word, or did not answer the Close frame.
                await _callEnds.CancelAsync().ConfigureAwait(false);
            }
        }

        // An empty message says that no more come, as the Close frame does, and the answer is still waited for: a
        // browser hands out nothing of what arrives once it has closed.
        private async Task<bool> TakeAsync(InnerGrpcCall made, ArrayBufferWriter<byte> message)
        {
            var text = Encoding.UTF8.GetString(message.WrittenSpan);
            message.ResetWrittenCount();
            if (string.IsNullOrWhiteSpace(text))
            {
                await made.CompleteAsync().ConfigureAwait(false);
                return false;
            }

            IMessage request;
            try
            {
                request = _call.InputType.Parser.ParseJson(text);
            }
            // Both of the parser's exceptions, for what is no JSON of the message and for what is no JSON.
            catch (IOException ex)
            {
                return await RefuseAsync(ex.Message).ConfigureAwait(false);
            }

            // False where the call has ended, which the client is being told.
            return await made.SendAsync(request, _callEnds.Token).ConfigureAwait(false);
        }

        private async Task<bool> RefuseAsync(string reason)
        {
            _refused = new Status(StatusCode.InvalidArgument, reason);
            await _callEnds.CancelAsync().ConfigureAwait(false);
            return false;
        }
    }

    private static string Fit(string reason)
    {
        var bytes = Encoding.UTF8.GetBytes(reason);
        if (bytes.Length <= MaxReasonBytes)
            return reason;
        var end = MaxReasonBytes;
        // Not within a character.
        while (end > 0 && (bytes[end] & 0xC0) == 0x80)
            end--;
        return Encoding.UTF8.GetString(bytes, 0, end);
    }
}
