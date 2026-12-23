using Kuestenlogik.Surgewave.Plugins;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Protocol.Amqp;

/// <summary>
/// Protocol plugin for the AMQP 0.9.1 adapter (RabbitMQ-compatible).
/// Runs as a BackgroundService with its own TCP listener.
/// </summary>
public sealed class SurgewaveAmqpProtocolPlugin : IProtocolPlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Protocol.Amqp";

    /// <inheritdoc/>
    public string DisplayName => "AMQP 0.9.1 Protocol";

    /// <inheritdoc/>
    public int DefaultPort => 5672;

    /// <inheritdoc/>
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>("Surgewave:Amqp:Enabled", false);

    /// <inheritdoc/>
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        => services.AddSurgewaveAmqp(configuration);
}
