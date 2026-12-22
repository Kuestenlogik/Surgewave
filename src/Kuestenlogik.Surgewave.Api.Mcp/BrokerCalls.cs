using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.IO.Pipelines;
using System.Text;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>What a call answered.</summary>
/// <param name="Status">How it ended; OK where the tool stopped listening.</param>
/// <param name="Messages">The messages of the answer.</param>
/// <param name="Stopped">Whether the tool stopped listening before the broker had ended the call.</param>
internal sealed record BrokerAnswer(Status Status, IReadOnlyList<IMessage> Messages, bool Stopped);

/// <summary>
/// Makes a call of the gRPC API on this broker (#355), as a request that begins where one from outside does: at the
/// start of the broker's pipeline, with the credentials and the address of the caller. Authentication, the gates, the
/// rights, the audit log and the passing on to another broker are those of every other request, not repeated here.
/// </summary>
internal sealed partial class BrokerCalls(IServiceScopeFactory scopes, ILogger<BrokerCalls> logger) : IStartupFilter
{
    private const int HeaderLength = 5;

    // What a refusal of a gate may say; it is a sentence or two.
    private const int MaxRefusalLength = 8 * 1024;

    // Of the MCP request itself, or of its connection. Everything else says who calls and goes along.
    private static readonly HashSet<string> OfTheRequest = new(StringComparer.OrdinalIgnoreCase)
    {
        "Accept", "Accept-Encoding", "Connection", "Content-Encoding", "Content-Length", "Content-Type", "Cookie", "Expect",
        "Keep-Alive", "Last-Event-ID", "Origin", "TE", "Trailer", "Transfer-Encoding", "Upgrade",
    };

    private RequestDelegate? _pipeline;

    /// <summary>Takes hold of the pipeline as a whole, before anything of it is in the way.</summary>
    public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
    {
        app.Use(pipeline => _pipeline = pipeline);
        next(app);
    };

    /// <summary>Makes the call of <paramref name="tool"/> for <paramref name="caller"/>.</summary>
    internal async Task<BrokerAnswer> InvokeAsync(
        HttpContext caller, McpTool tool, McpArguments arguments, CancellationToken cancellationToken)
    {
        var pipeline = _pipeline ?? throw new InvalidOperationException("The broker serves no requests yet.");
        var call = tool.Call;

        using var aborted = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var listening = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var body = new Pipe();
        using var request = new MemoryStream(Frame(arguments.Requests), writable: false);
        var response = new InnerResponse();
        var features = FeaturesOf(caller, tool, request, response, body.Writer, aborted);
        var context = new DefaultHttpContext(features) { ServiceScopeFactory = scopes };

        if (call.IsServerStreaming)
            listening.CancelAfter(arguments.Wait);

        // On its own: a pipeline that answers without waiting once would keep the reader below from starting.
        var running = Task.Run(() => RunAsync(pipeline, context, response, body.Writer, call), CancellationToken.None);
        var answer = new Answer(call.OutputType.Parser, call.IsServerStreaming ? arguments.PageSize : int.MaxValue);
        var stopped = false;
        try
        {
            stopped = !await answer.ReadAsync(body.Reader, response, listening.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            stopped = true;
        }
        finally
        {
            await aborted.CancelAsync().ConfigureAwait(false);
            await body.Reader.CompleteAsync().ConfigureAwait(false);
            await running.ConfigureAwait(false);
        }

        return new BrokerAnswer(
            stopped ? Status.DefaultSuccess : StatusOf(response, answer.Refusal), answer.Messages, stopped);
    }

    private async Task RunAsync(
        RequestDelegate pipeline, HttpContext context, InnerResponse response, PipeWriter body, MethodDescriptor call)
    {
        try
        {
            await pipeline(context).ConfigureAwait(false);
            await context.Response.CompleteAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            // The caller went, or the tool has what it asked for.
        }
#pragma warning disable CA1031 // As a server does with a request that fails: the caller is told, the broker goes on.
        catch (Exception ex)
#pragma warning restore CA1031
        {
            if (!context.RequestAborted.IsCancellationRequested)
            {
                LogFailed(logger, ex, call.FullName);
                response.StatusCode = StatusCodes.Status500InternalServerError;
            }
        }
        finally
        {
            await body.CompleteAsync().ConfigureAwait(false);
            await response.CompleteAsync().ConfigureAwait(false);
        }
    }

    private static FeatureCollection FeaturesOf(
        HttpContext caller, McpTool tool, Stream request, InnerResponse response, PipeWriter body, CancellationTokenSource aborted)
    {
        IHeaderDictionary headers = new HeaderDictionary();
        foreach (var (name, values) in caller.Request.Headers)
        {
            if (!OfTheRequest.Contains(name)
                && !name.StartsWith("Mcp-", StringComparison.OrdinalIgnoreCase)
                && !name.StartsWith("grpc-", StringComparison.OrdinalIgnoreCase)
                && !name.StartsWith(':'))
            {
                headers[name] = values;
            }
        }
        headers.ContentType = "application/grpc";
        headers.ContentLength = request.Length;
        headers.TE = "trailers";

        var path = $"/{tool.Call.Service.FullName}/{tool.Call.Name}";
        var features = new FeatureCollection();
        features.Set<IHttpRequestFeature>(new HttpRequestFeature
        {
            // What gRPC runs over, whatever the MCP client speaks: this request is on no connection.
            Protocol = HttpProtocol.Http2,
            Scheme = caller.Request.Scheme,
            Method = HttpMethods.Post,
            PathBase = caller.Request.PathBase.Value ?? "",
            Path = path,
            RawTarget = caller.Request.PathBase.Value + path,
            Headers = headers,
            Body = request,
        });
        features.Set<IHttpResponseFeature>(response);
        features.Set<IHttpResponseTrailersFeature>(response);
        features.Set<IHttpResponseBodyFeature>(new StreamResponseBodyFeature(body.AsStream(leaveOpen: true)));
        features.Set<IHttpRequestLifetimeFeature>(new InnerLifetime(aborted));
        features.Set<IHttpConnectionFeature>(new HttpConnectionFeature
        {
            ConnectionId = caller.Connection.Id,
            RemoteIpAddress = caller.Connection.RemoteIpAddress,
            RemotePort = caller.Connection.RemotePort,
            LocalIpAddress = caller.Connection.LocalIpAddress,
            LocalPort = caller.Connection.LocalPort,
        });
        if (caller.Features.Get<ITlsConnectionFeature>() is { } tls)
            features.Set(tls);
        features.Set(new McpCall(tool.Verb));
        return features;
    }

    // A message is preceded by whether it is compressed, and its length.
    private static byte[] Frame(IReadOnlyList<IMessage> messages)
    {
        var frames = new byte[messages.Sum(message => HeaderLength + message.CalculateSize())];
        var rest = frames.AsSpan();
        foreach (var message in messages)
        {
            var length = message.CalculateSize();
            BinaryPrimitives.WriteInt32BigEndian(rest[1..], length);
            message.WriteTo(rest.Slice(HeaderLength, length));
            rest = rest[(HeaderLength + length)..];
        }
        return frames;
    }

    private static Status StatusOf(InnerResponse response, string refusal)
    {
        // At the end of the answer, or with its head where there is nothing else to say.
        var written = response.Trailers["grpc-status"] is { Count: > 0 } trailer ? trailer : response.Headers["grpc-status"];
        var reason = response.Trailers["grpc-message"] is { Count: > 0 } detail ? detail : response.Headers["grpc-message"];
        if (int.TryParse(written.ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var code))
            return new Status((StatusCode)code, Uri.UnescapeDataString(reason.ToString()));

        // Not answered by the call but by a gate before it; the codes a gRPC client reads from these as well.
        return new Status(
            response.StatusCode switch
            {
                StatusCodes.Status400BadRequest => StatusCode.Internal,
                StatusCodes.Status401Unauthorized => StatusCode.Unauthenticated,
                StatusCodes.Status403Forbidden => StatusCode.PermissionDenied,
                StatusCodes.Status404NotFound => StatusCode.Unimplemented,
                StatusCodes.Status429TooManyRequests or StatusCodes.Status502BadGateway or StatusCodes.Status503ServiceUnavailable
                    or StatusCodes.Status504GatewayTimeout => StatusCode.Unavailable,
                _ => StatusCode.Unknown,
            },
            refusal.Length > 0 ? refusal : $"The broker answered HTTP {response.StatusCode}.");
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "The call {Call} of an MCP tool failed")]
    private static partial void LogFailed(ILogger logger, Exception ex, string call);

    /// <summary>Reads the messages of an answer as they are written.</summary>
    private sealed class Answer(MessageParser parser, int limit)
    {
        public List<IMessage> Messages { get; } = [];

        /// <summary>What a gate wrote instead of messages.</summary>
        public string Refusal { get; private set; } = "";

        /// <summary>Returns true where the answer has ended, false where it was enough before.</summary>
        public async Task<bool> ReadAsync(PipeReader body, InnerResponse response, CancellationToken cancellationToken)
        {
            while (true)
            {
                var read = await body.ReadAsync(cancellationToken).ConfigureAwait(false);
                var rest = read.Buffer;
                var isGrpc = response.StatusCode == StatusCodes.Status200OK
                    && response.Headers.ContentType.ToString().StartsWith("application/grpc", StringComparison.OrdinalIgnoreCase);
                if (!isGrpc)
                {
                    if (read.IsCompleted || rest.Length >= MaxRefusalLength)
                    {
                        Refusal = Encoding.UTF8.GetString(rest.Slice(0, Math.Min(rest.Length, MaxRefusalLength)));
                        return true;
                    }
                    body.AdvanceTo(rest.Start, rest.End);
                    continue;
                }

                while (Messages.Count < limit && TryRead(ref rest, out var message))
                    Messages.Add(message);
                var ended = read.IsCompleted && (Messages.Count < limit || rest.IsEmpty);
                body.AdvanceTo(rest.Start, rest.End);
                if (read.IsCompleted || Messages.Count >= limit)
                    return ended;
            }
        }

        private bool TryRead(ref ReadOnlySequence<byte> buffer, out IMessage message)
        {
            message = null!;
            if (buffer.Length < HeaderLength)
                return false;
            Span<byte> header = stackalloc byte[HeaderLength];
            buffer.Slice(0, HeaderLength).CopyTo(header);
            var length = BinaryPrimitives.ReadUInt32BigEndian(header[1..]);
            if (buffer.Length < HeaderLength + length)
                return false;
            message = parser.ParseFrom(buffer.Slice(HeaderLength, length));
            buffer = buffer.Slice(HeaderLength + length);
            return true;
        }
    }

    /// <summary>The head and the trailers of the answer, and what is to be released with it.</summary>
    private sealed class InnerResponse : HttpResponseFeature, IHttpResponseTrailersFeature
    {
        private readonly Stack<(Func<object, Task> Callback, object State)> _onCompleted = new();

        public IHeaderDictionary Trailers { get; set; } = new HeaderDictionary();

        public override void OnCompleted(Func<object, Task> callback, object state) => _onCompleted.Push((callback, state));

        public async Task CompleteAsync()
        {
            while (_onCompleted.TryPop(out var completed))
                await completed.Callback(completed.State).ConfigureAwait(false);
        }
    }

    private sealed class InnerLifetime(CancellationTokenSource aborted) : IHttpRequestLifetimeFeature
    {
        public CancellationToken RequestAborted { get; set; } = aborted.Token;

        public void Abort() => aborted.Cancel();
    }
}
