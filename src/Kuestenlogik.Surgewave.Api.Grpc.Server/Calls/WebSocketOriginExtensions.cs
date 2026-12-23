using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;

/// <summary>Takes WebSockets from the web pages that may open one.</summary>
public static class WebSocketOriginExtensions
{
    /// <summary>
    /// Takes WebSockets, whichever endpoint they are for, from clients that are no browsers and from pages of the broker's
    /// own origin and of these. A browser lets any page open a WebSocket to any address, and names the page alone.
    /// </summary>
    /// <param name="app">The host, before its endpoints.</param>
    /// <param name="allowedOrigins">The further origins, such as <c>https://dashboard.example.com</c>.</param>
    public static IApplicationBuilder UseWebSocketsOf(this IApplicationBuilder app, IEnumerable<string> allowedOrigins)
    {
        ArgumentNullException.ThrowIfNull(app);
        var origins = allowedOrigins.Select(origin => origin.TrimEnd('/')).ToHashSet(StringComparer.OrdinalIgnoreCase);
        app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(30) });
        return app.Use((context, next) => !context.WebSockets.IsWebSocketRequest || IsAllowed(context.Request, origins)
            ? next(context)
            : RefuseAsync(context));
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

    private static Task RefuseAsync(HttpContext context)
    {
        context.Response.StatusCode = StatusCodes.Status403Forbidden;
        return context.Response.WriteAsJsonAsync(
            new { error = "This origin may not open a WebSocket. Surgewave:Security:WebSocketOrigins names those that may." },
            context.RequestAborted);
    }
}
