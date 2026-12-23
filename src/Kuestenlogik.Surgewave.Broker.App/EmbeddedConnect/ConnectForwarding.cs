using System.Net;
using Microsoft.AspNetCore.Http.Features;

namespace Kuestenlogik.Surgewave.Broker.EmbeddedConnect;

/// <summary>
/// Answers the Connect and pipeline API on every broker of a cluster (#282): a request to a broker that does not run
/// the worker is passed to the one that does, REST and gRPC alike, and its answer passed back as it arrives.
/// </summary>
/// <remarks>
/// It sits behind the broker's own gates, and the other broker's apply again: the credentials of the caller go with
/// the request. A request is passed on once: two brokers that disagree about who runs the worker answer 503, not each
/// other.
/// </remarks>
/// <param name="client">Sends the forwarded requests.</param>
/// <param name="target">Where the broker that runs the worker serves REST, or gRPC with <c>true</c>; null when that is
/// this broker.</param>
/// <param name="logger">Receives what is worth logging.</param>
internal sealed partial class ConnectForwarding(HttpClient client, Func<bool, ConnectForwarding.Target?> target, ILogger logger)
{
    /// <summary>The broker that runs the worker, with the address of its endpoint where that is known.</summary>
    public sealed record Target(int? BrokerId, Uri? Address);

    /// <summary>Marks a request that was passed on.</summary>
    internal const string ForwardedHeader = "X-Surgewave-Connect-Forwarded";

    private const string GrpcService = "/klsurgewave.ConnectService";

    // Of one connection (RFC 9110, 7.6.1), or set anew for the next one.
    private static readonly HashSet<string> OfTheConnection = new(StringComparer.OrdinalIgnoreCase)
    {
        "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection", "TE", "Trailer",
        "Transfer-Encoding", "Upgrade", "Host", "Expect",
    };

    public async Task InvokeAsync(HttpContext context, RequestDelegate next)
    {
        var path = context.Request.Path;
        if (!IsAnsweredByTheWorker(path)
            || context.Request.Headers.ContainsKey(ForwardedHeader)
            || target(path.StartsWithSegments(GrpcService)) is not { } worker)
        {
            await next(context).ConfigureAwait(false);
            return;
        }

        if (worker.Address is null)
        {
            await RefuseAsync(context, worker.BrokerId is { } id
                ? $"Connect runs on broker {id}, whose address this broker does not know."
                : "No broker runs Connect at the moment.").ConfigureAwait(false);
            return;
        }

        await ForwardAsync(context, worker.BrokerId, worker.Address).ConfigureAwait(false);
    }

    /// <summary>
    /// The paths whose answer depends on the running connectors and pipelines. The connector types a broker offers
    /// under <c>/api/connectors</c> are its own.
    /// </summary>
    internal static bool IsAnsweredByTheWorker(PathString path)
    {
        if (path.StartsWithSegments(GrpcService) || path.StartsWithSegments("/api/pipelines"))
            return true;
        if (path.StartsWithSegments("/api/plugins", out var plugin))
            return plugin.Value?.EndsWith("/restart-pipelines", StringComparison.OrdinalIgnoreCase) == true;
        if (!path.StartsWithSegments("/v3", out var rest))
            return false;
        // /v3/clusters/{id}/connectors is the same as /v3/connectors.
        if (rest.StartsWithSegments("/clusters", out var cluster) && cluster.Value is { Length: > 1 } named)
            rest = named.IndexOf('/', 1) is var end and > 0 ? new PathString(named[end..]) : PathString.Empty;
        return rest.StartsWithSegments("/connectors") || rest.StartsWithSegments("/connector-plugins");
    }

    private async Task ForwardAsync(HttpContext context, int? brokerId, Uri address)
    {
        var aborted = context.RequestAborted;
        using var request = Copy(context, address);
        HttpResponseMessage response;
        try
        {
            response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, aborted).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (aborted.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex) when (ex is HttpRequestException or OperationCanceledException or IOException)
        {
            LogUnreachable(logger, ex, brokerId, address);
            await RefuseAsync(context, $"Connect runs on broker {brokerId}, which did not answer.").ConfigureAwait(false);
            return;
        }

        using (response)
        {
            try
            {
                await CopyBackAsync(response, context.Response, aborted).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (aborted.IsCancellationRequested)
            {
                // The caller went.
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException)
            {
                // Part of the answer is out: only a broken connection still says that the rest is missing.
                LogUnreachable(logger, ex, brokerId, address);
                context.Abort();
            }
        }
    }

    private static HttpRequestMessage Copy(HttpContext context, Uri address)
    {
        var incoming = context.Request;
        var grpc = incoming.Path.StartsWithSegments(GrpcService);
        var request = new HttpRequestMessage(
            HttpMethod.Parse(incoming.Method),
            new Uri(address, incoming.PathBase.Add(incoming.Path).ToUriComponent() + incoming.QueryString.ToUriComponent()));
        if (grpc)
        {
            request.Version = HttpVersion.Version20;
            request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;
            request.Headers.TE.ParseAdd("trailers");
        }

        if (context.Features.Get<IHttpRequestBodyDetectionFeature>()?.CanHaveBody ?? incoming.ContentLength > 0)
            request.Content = new StreamContent(incoming.Body);

        foreach (var (name, values) in incoming.Headers)
        {
            if (OfTheConnection.Contains(name))
                continue;
            if (!request.Headers.TryAddWithoutValidation(name, (IEnumerable<string?>)values))
                request.Content?.Headers.TryAddWithoutValidation(name, (IEnumerable<string?>)values);
        }
        request.Headers.TryAddWithoutValidation(ForwardedHeader, "1");
        return request;
    }

    private static async Task CopyBackAsync(HttpResponseMessage response, HttpResponse answer, CancellationToken cancellationToken)
    {
        answer.StatusCode = (int)response.StatusCode;
        foreach (var (name, values) in response.Headers.NonValidated.Concat(response.Content.Headers.NonValidated))
        {
            if (!OfTheConnection.Contains(name))
                answer.Headers.Append(name, values.ToArray());
        }

        // The head goes out before the body has begun: a stream of events may begin much later.
        await answer.StartAsync(cancellationToken).ConfigureAwait(false);
        var body = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        await using (body.ConfigureAwait(false))
        {
            var buffer = new byte[16 * 1024];
            int read;
            while ((read = await body.ReadAsync(buffer, cancellationToken).ConfigureAwait(false)) > 0)
            {
                await answer.Body.WriteAsync(buffer.AsMemory(0, read), cancellationToken).ConfigureAwait(false);
                await answer.Body.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        // The status of a gRPC call.
        if (answer.SupportsTrailers())
        {
            foreach (var (name, values) in response.TrailingHeaders.NonValidated)
                answer.AppendTrailer(name, values.ToArray());
        }
    }

    // A gRPC client reads 503 as UNAVAILABLE.
    private static async Task RefuseAsync(HttpContext context, string reason)
    {
        context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
        context.Response.Headers.RetryAfter = "1";
        await context.Response.WriteAsJsonAsync(new { error = reason }, context.RequestAborted).ConfigureAwait(false);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Connect runs on broker {BrokerId}, which did not answer at {Address}")]
    private static partial void LogUnreachable(ILogger logger, Exception ex, int? brokerId, Uri address);
}
