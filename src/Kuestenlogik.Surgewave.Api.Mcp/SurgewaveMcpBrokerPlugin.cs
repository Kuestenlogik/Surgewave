using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// Broker plugin for the MCP server (#355): the calls of the gRPC API as tools for AI agents.
/// </summary>
public sealed class SurgewaveMcpBrokerPlugin : IBrokerPlugin
{
    /// <inheritdoc />
    public string FeatureId => "Surgewave.Api.Mcp";

    /// <inheritdoc />
    public string DisplayName => "MCP server";

    /// <inheritdoc />
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>($"{McpConfig.SectionName}:{nameof(McpConfig.Enabled)}", false);

    /// <inheritdoc />
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        => services.AddSurgewaveMcp();

    /// <inheritdoc />
    public void Configure(object host, IServiceProvider services)
    {
        if (host is not WebApplication app)
            return;

        var config = new McpConfig();
        services.GetRequiredService<IConfiguration>().GetSection(McpConfig.SectionName).Bind(config);
        app.MapSurgewaveMcp(config);
    }
}
