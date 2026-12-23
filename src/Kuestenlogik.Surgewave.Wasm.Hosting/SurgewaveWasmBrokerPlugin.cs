using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Wasm;

/// <summary>
/// Broker plugin for the WebAssembly plugin subsystem.
/// </summary>
public sealed class SurgewaveWasmBrokerPlugin : IBrokerPlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Wasm";

    /// <inheritdoc/>
    public string DisplayName => "WebAssembly Plugins";

    /// <inheritdoc/>
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>("Surgewave:Wasm:Enabled", false);

    /// <inheritdoc/>
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        => services.AddSurgewaveWasm(configuration);

    /// <inheritdoc/>
    public void Configure(object host, IServiceProvider services)
    {
        if (host is IEndpointRouteBuilder endpoints)
            endpoints.MapWasmPluginApi();
    }
}
