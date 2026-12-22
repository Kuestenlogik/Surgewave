using System.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>Registers and maps the MCP server.</summary>
public static class McpServiceExtensions
{
    private const string Instructions =
        "The tools of a Surgewave broker, a Kafka-compatible event streaming platform. Each tool is a call of the " +
        "broker's gRPC API and is named <service>_<call>. Every broker of a cluster answers. A cluster_id may be left " +
        "out: a broker knows its own cluster only. Keys and values of records are base64.";

    /// <summary>Registers the MCP server and its tools.</summary>
    public static IServiceCollection AddSurgewaveMcp(this IServiceCollection services)
    {
        services.AddHttpContextAccessor();
        services.AddInnerGrpcCalls();
        services.AddSingleton<McpToolHandler>();

        services.AddMcpServer(options =>
            {
                options.ServerInfo = new Implementation
                {
                    Name = "surgewave",
                    Title = "Surgewave",
                    Version = typeof(McpServiceExtensions).Assembly
                        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "0.0.0",
                };
                options.ServerInstructions = Instructions;
            })
            // No request depends on an earlier one, so any broker behind a load balancer answers it.
            .WithHttpTransport(options => options.Stateless = true)
            .WithListToolsHandler(static (_, _) => ValueTask.FromResult(new ListToolsResult
            {
                Tools = [.. McpToolCatalog.Tools.Select(tool => tool.Definition)],
            }))
            .WithCallToolHandler(static (request, cancellationToken) =>
                request.Services!.GetRequiredService<McpToolHandler>().CallAsync(request.Params, cancellationToken));

        return services;
    }

    /// <summary>Maps the MCP server to the path of its configuration.</summary>
    public static IEndpointConventionBuilder MapSurgewaveMcp(this IEndpointRouteBuilder endpoints, McpConfig config)
    {
        var allowed = config.AllowedOrigins.Select(origin => origin.TrimEnd('/')).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var mapped = endpoints.MapMcp(config.Path);
        mapped.Add(builder =>
        {
            // Every request is a POST, whatever tool it calls. What the caller may do is judged on the call of the tool.
            builder.Metadata.Add(new ActsAs(HttpMethods.Get));
            if (builder.RequestDelegate is { } answer)
                builder.RequestDelegate = context => IsAllowed(context.Request, allowed) ? answer(context) : Refuse(context);
        });
        return mapped;
    }

    private static bool IsAllowed(HttpRequest request, HashSet<string> origins)
    {
        var origin = request.Headers.Origin;
        return origin.Count == 0 || (origin.Count == 1 && origins.Contains(origin[0] ?? ""));
    }

    private static Task Refuse(HttpContext context)
    {
        context.Response.StatusCode = StatusCodes.Status403Forbidden;
        return context.Response.WriteAsJsonAsync(
            new { error = "This origin may not call the MCP server. Surgewave:Mcp:AllowedOrigins names those that may." },
            context.RequestAborted);
    }
}
