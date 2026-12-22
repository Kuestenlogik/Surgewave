using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;

/// <summary>
/// Makes calls of the gRPC API on this broker for what is offered beside gRPC: the tools of the MCP server (#355) and
/// the WebSocket form of the calls that take a stream (#352).
/// </summary>
/// <remarks>
/// Such a call is a request that begins where one from outside does, at the start of the broker's pipeline, with the
/// headers and the address of the caller. Authentication, the gates, the rights, the audit log and the passing on to
/// another broker are those of every other request, not repeated here.
/// </remarks>
public sealed class InnerGrpcCalls(IServiceScopeFactory scopes, ILogger<InnerGrpcCalls> logger) : IStartupFilter
{
    // Of the request that led here, or of its connection. Everything else says who calls and goes along.
    private static readonly HashSet<string> OfTheRequest = new(StringComparer.OrdinalIgnoreCase)
    {
        "Accept", "Accept-Encoding", "Connection", "Content-Encoding", "Content-Length", "Content-Type", "Cookie", "Expect",
        "Keep-Alive", "Last-Event-ID", "Origin", "TE", "Trailer", "Transfer-Encoding", "Upgrade",
    };

    private static readonly string[] OfTheProtocol = ["Mcp-", "grpc-", "Sec-WebSocket-", ":"];

    private RequestDelegate? _pipeline;

    /// <summary>Takes hold of the pipeline as a whole, before anything of it is in the way.</summary>
    public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
    {
        app.Use(pipeline => _pipeline = pipeline);
        next(app);
    };

    /// <summary>
    /// Begins <paramref name="call"/> for <paramref name="caller"/>. It is judged by the verb of its REST form.
    /// </summary>
    public InnerGrpcCall Start(HttpContext caller, MethodDescriptor call, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(caller);
        ArgumentNullException.ThrowIfNull(call);
        var pipeline = _pipeline ?? throw new InvalidOperationException("The broker serves no requests yet.");
        return InnerGrpcCall.Start(pipeline, scopes, FeaturesOf(caller, call), call, logger, cancellationToken);
    }

    private static FeatureCollection FeaturesOf(HttpContext caller, MethodDescriptor call)
    {
        IHeaderDictionary headers = new HeaderDictionary();
        foreach (var (name, values) in caller.Request.Headers)
        {
            if (!OfTheRequest.Contains(name)
                && !OfTheProtocol.Any(prefix => name.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)))
            {
                headers[name] = values;
            }
        }
        headers.ContentType = "application/grpc";
        headers.TE = "trailers";

        var path = $"/{call.Service.FullName}/{call.Name}";
        var features = new FeatureCollection();
        features.Set<IHttpRequestFeature>(new HttpRequestFeature
        {
            // What gRPC runs over, whatever the caller speaks: this request is on no connection.
            Protocol = HttpProtocol.Http2,
            Scheme = caller.Request.Scheme,
            Method = HttpMethods.Post,
            PathBase = caller.Request.PathBase.Value ?? "",
            Path = path,
            RawTarget = caller.Request.PathBase.Value + path,
            Headers = headers,
        });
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
        // A gRPC request is a POST whether it reads or changes.
        features.Set(new ActsAs(GrpcApi.RestFormOf(call).Verb));
        return features;
    }
}

/// <summary>Registers <see cref="InnerGrpcCalls"/>.</summary>
public static class InnerGrpcCallsExtensions
{
    /// <summary>Registers <see cref="InnerGrpcCalls"/>, once however often it is asked for.</summary>
    public static IServiceCollection AddInnerGrpcCalls(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(service => service.ServiceType == typeof(InnerGrpcCalls)))
            return services;
        services.AddSingleton<InnerGrpcCalls>();
        services.AddSingleton<IStartupFilter>(provider => provider.GetRequiredService<InnerGrpcCalls>());
        return services;
    }
}
