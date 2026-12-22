using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.IO.Pipelines;
using System.Text;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;

/// <summary>
/// A call that <see cref="InnerGrpcCalls"/> has begun. One caller sends and one reads, at the same time where the call
/// is a conversation; disposed, the call is ended.
/// </summary>
public sealed partial class InnerGrpcCall : IAsyncDisposable
{
    private const int HeaderLength = 5;

    // What a refusal of a gate may say; it is a sentence or two.
    private const int MaxRefusalLength = 8 * 1024;

    private readonly Pipe _request = new();
    private readonly Pipe _answer = new();
    private readonly InnerResponse _response = new();
    private readonly CancellationTokenSource _aborted;
    private readonly MethodDescriptor _call;
    private readonly ILogger _logger;
    private Task _running = Task.CompletedTask;
    private string _refusal = "";

    private InnerGrpcCall(MethodDescriptor call, ILogger logger, CancellationToken cancellationToken)
    {
        _call = call;
        _logger = logger;
        _aborted = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
    }

    /// <summary>How the call ended, once <see cref="ReadAsync"/> has answered null.</summary>
    public Status Status { get; private set; } = Status.DefaultSuccess;

    internal static InnerGrpcCall Start(
        RequestDelegate pipeline, IServiceScopeFactory scopes, FeatureCollection features, MethodDescriptor call,
        ILogger logger, CancellationToken cancellationToken)
    {
        var started = new InnerGrpcCall(call, logger, cancellationToken);
        features.GetRequiredFeature<IHttpRequestFeature>().Body = started._request.Reader.AsStream();
        features.Set<IHttpRequestBodyDetectionFeature>(HasABody.Instance);
        features.Set<IHttpResponseFeature>(started._response);
        features.Set<IHttpResponseTrailersFeature>(started._response);
        features.Set<IHttpResponseBodyFeature>(new StreamResponseBodyFeature(started._answer.Writer.AsStream(leaveOpen: true)));
        features.Set<IHttpRequestLifetimeFeature>(new Lifetime(started._aborted));
        var context = new DefaultHttpContext(features) { ServiceScopeFactory = scopes };

        // On its own: a pipeline that answers without waiting once would keep the caller from reading.
        started._running = Task.Run(() => started.RunAsync(pipeline, context), CancellationToken.None);
        return started;
    }

    /// <summary>Sends a message. False where the call reads no more, and with it the message is lost.</summary>
    public async ValueTask<bool> SendAsync(IMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        // It is preceded by whether it is compressed, and its length.
        var length = message.CalculateSize();
        var frame = _request.Writer.GetMemory(HeaderLength + length)[..(HeaderLength + length)];
        frame.Span[0] = 0;
        BinaryPrimitives.WriteInt32BigEndian(frame.Span[1..], length);
        message.WriteTo(frame.Span[HeaderLength..]);
        _request.Writer.Advance(frame.Length);
        return !(await _request.Writer.FlushAsync(cancellationToken).ConfigureAwait(false)).IsCompleted;
    }

    /// <summary>Tells the call that no more messages come.</summary>
    public ValueTask CompleteAsync() => _request.Writer.CompleteAsync();

    /// <summary>The next message of the answer; null where it has ended, with its <see cref="Status"/>.</summary>
    public async ValueTask<IMessage?> ReadAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            var read = await _answer.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            var rest = read.Buffer;
            if (IsGrpc())
            {
                if (TryRead(ref rest, out var message))
                {
                    _answer.Reader.AdvanceTo(rest.Start);
                    return message;
                }
            }
            else if (read.IsCompleted || rest.Length >= MaxRefusalLength)
            {
                _refusal = Encoding.UTF8.GetString(rest.Slice(0, Math.Min(rest.Length, MaxRefusalLength)));
                Status = StatusOf();
                _answer.Reader.AdvanceTo(rest.End);
                return null;
            }

            _answer.Reader.AdvanceTo(rest.Start, rest.End);
            if (read.IsCompleted)
            {
                // The rest of the answer, if there is one, was cut off with the call.
                cancellationToken.ThrowIfCancellationRequested();
                Status = StatusOf();
                return null;
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await _aborted.CancelAsync().ConfigureAwait(false);
        await _answer.Reader.CompleteAsync().ConfigureAwait(false);
        await _running.ConfigureAwait(false);
        _aborted.Dispose();
    }

    private async Task RunAsync(RequestDelegate pipeline, HttpContext context)
    {
        try
        {
            await pipeline(context).ConfigureAwait(false);
            await context.Response.CompleteAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            // The caller went, or has what it asked for.
        }
#pragma warning disable CA1031 // As a server does with a request that fails: the caller is told, the broker goes on.
        catch (Exception ex)
#pragma warning restore CA1031
        {
            if (!context.RequestAborted.IsCancellationRequested)
            {
                LogFailed(_logger, ex, _call.FullName);
                _response.StatusCode = StatusCodes.Status500InternalServerError;
            }
        }
        finally
        {
            // Whoever still sends is told that nobody reads.
            await _request.Reader.CompleteAsync().ConfigureAwait(false);
            await _answer.Writer.CompleteAsync().ConfigureAwait(false);
            await _response.CompleteAsync().ConfigureAwait(false);
        }
    }

    private bool IsGrpc() =>
        _response.StatusCode == StatusCodes.Status200OK
        && ((IHeaderDictionary)_response.Headers).ContentType.ToString().StartsWith("application/grpc", StringComparison.OrdinalIgnoreCase);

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
        message = _call.OutputType.Parser.ParseFrom(buffer.Slice(HeaderLength, length));
        buffer = buffer.Slice(HeaderLength + length);
        return true;
    }

    private Status StatusOf()
    {
        // At the end of the answer, or with its head where there is nothing else to say.
        var written = _response.Trailers["grpc-status"] is { Count: > 0 } trailer ? trailer : _response.Headers["grpc-status"];
        var reason = _response.Trailers["grpc-message"] is { Count: > 0 } detail ? detail : _response.Headers["grpc-message"];
        if (int.TryParse(written.ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var code))
            return new Status((StatusCode)code, Uri.UnescapeDataString(reason.ToString()));

        // Not answered by the call but by a gate before it; the codes a gRPC client reads from these as well.
        return new Status(
            _response.StatusCode switch
            {
                StatusCodes.Status400BadRequest => StatusCode.Internal,
                StatusCodes.Status401Unauthorized => StatusCode.Unauthenticated,
                StatusCodes.Status403Forbidden => StatusCode.PermissionDenied,
                StatusCodes.Status404NotFound => StatusCode.Unimplemented,
                StatusCodes.Status429TooManyRequests or StatusCodes.Status502BadGateway or StatusCodes.Status503ServiceUnavailable
                    or StatusCodes.Status504GatewayTimeout => StatusCode.Unavailable,
                _ => StatusCode.Unknown,
            },
            _refusal.Length > 0 ? _refusal : $"The broker answered HTTP {_response.StatusCode}.");
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "The call {Call} failed")]
    private static partial void LogFailed(ILogger logger, Exception ex, string call);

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

    private sealed class Lifetime(CancellationTokenSource aborted) : IHttpRequestLifetimeFeature
    {
        public CancellationToken RequestAborted { get; set; } = aborted.Token;

        public void Abort() => aborted.Cancel();
    }

    // A gate that passes the request on asks for it, since no length is named.
    private sealed class HasABody : IHttpRequestBodyDetectionFeature
    {
        public static readonly HasABody Instance = new();

        public bool CanHaveBody => true;
    }
}
