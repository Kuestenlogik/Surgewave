using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>
/// Registers clients of the broker that runs in the same host. Those of a broker elsewhere are registered by the package
/// Kuestenlogik.Surgewave.Client.Hosting.
/// </summary>
public static class EmbeddedBrokerClientExtensions
{
    /// <summary>
    /// Adds a typed Surgewave producer that connects to the embedded Surgewave broker.
    /// </summary>
    /// <example>
    /// <code>
    /// builder.AddSurgewave();
    /// builder.Services.AddSurgewaveProducerForEmbeddedBroker&lt;string, Order&gt;();
    /// </code>
    /// </example>
    public static IServiceCollection AddSurgewaveProducerForEmbeddedBroker<TKey, TValue>(
        this IServiceCollection services,
        Action<SurgewaveProducerOptions<TKey, TValue>>? configure = null)
    {
        services.AddSingleton(sp =>
        {
            var surgewave = sp.GetRequiredService<Kuestenlogik.Surgewave.Runtime.SurgewaveRuntime>();
            var options = new SurgewaveProducerOptions<TKey, TValue>
            {
                BootstrapServers = surgewave.BootstrapServers
            };
            configure?.Invoke(options);
            return new SurgewaveProducer<TKey, TValue>(options);
        });

        return services;
    }

    /// <summary>
    /// Adds a typed Surgewave consumer that connects to the embedded Surgewave broker.
    /// </summary>
    public static IServiceCollection AddSurgewaveConsumerForEmbeddedBroker<TKey, TValue>(
        this IServiceCollection services,
        Action<SurgewaveConsumerOptions<TKey, TValue>>? configure = null)
    {
        services.AddSingleton(sp =>
        {
            var surgewave = sp.GetRequiredService<Kuestenlogik.Surgewave.Runtime.SurgewaveRuntime>();
            var options = new SurgewaveConsumerOptions<TKey, TValue>
            {
                BootstrapServers = surgewave.BootstrapServers
            };
            configure?.Invoke(options);
            return new SurgewaveConsumer<TKey, TValue>(options);
        });

        return services;
    }
}
