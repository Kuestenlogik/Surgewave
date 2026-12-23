using System.Net.WebSockets;
using Kuestenlogik.Surgewave.Gateway.WebSocket;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Gateway.Tests.WebSocket;

/// <summary>A browser lets any page open a WebSocket to the gateway. The gateway did not look at which page it was.</summary>
public sealed class WebSocketOriginTests
{
    [Theory]
    [InlineData(null, StatusCodes.Status404NotFound)]
    [InlineData("http://gateway:8080", StatusCodes.Status404NotFound)]
    [InlineData("https://dashboard.example.com", StatusCodes.Status404NotFound)]
    [InlineData("https://evil.example.com", StatusCodes.Status403Forbidden)]
    [InlineData("null", StatusCodes.Status403Forbidden)]
    public async Task APageOfAnotherOriginIsRefused(string? origin, int expected)
    {
        var config = new GatewayConfig { WebSocket = { AllowedOrigins = ["https://dashboard.example.com/"] } };
        await using var registry = new ClusterRegistry(config, NullLogger<ClusterRegistry>.Instance);
        await using var services = new ServiceCollection().BuildServiceProvider();
        var middleware = new WebSocketMiddleware(
            _ => Task.CompletedTask, config, registry, null!, services, NullLogger<WebSocketMiddleware>.Instance);
        var context = new DefaultHttpContext();
        context.Features.Set<IHttpWebSocketFeature>(new Upgrade());
        (context.Request.Scheme, context.Request.Host, context.Request.Path) = ("http", new HostString("gateway:8080"), "/ws/clusters/nowhere");
        if (origin is not null)
            context.Request.Headers.Origin = origin;

        await middleware.InvokeAsync(context);

        // The cluster is not there, which only those hear who may ask.
        Assert.Equal(expected, context.Response.StatusCode);
    }

    private sealed class Upgrade : IHttpWebSocketFeature
    {
        public bool IsWebSocketRequest => true;

        public Task<System.Net.WebSockets.WebSocket> AcceptAsync(WebSocketAcceptContext context) => throw new WebSocketException();
    }
}
