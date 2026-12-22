using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Runtime;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>
/// Extension methods for adding Surgewave broker to an ASP.NET Core application.
/// </summary>
public static class SurgewaveHostingExtensions
{
    /// <summary>
    /// Adds a Surgewave broker to the host with default configuration.
    /// Configuration is read from "Surgewave" section in appsettings.json.
    /// </summary>
    /// <example>
    /// <code>
    /// var builder = WebApplication.CreateBuilder(args);
    /// builder.AddSurgewave();
    /// </code>
    /// </example>
    public static IHostApplicationBuilder AddSurgewave(this IHostApplicationBuilder builder)
    {
        return builder.AddSurgewave(SurgewaveOptions.SectionName);
    }

    /// <summary>
    /// Adds a Surgewave broker to the host with configuration from a named section.
    /// </summary>
    /// <param name="builder">The host application builder.</param>
    /// <param name="configurationSectionName">The configuration section name.</param>
    /// <example>
    /// <code>
    /// var builder = WebApplication.CreateBuilder(args);
    /// builder.AddSurgewave("MySurgewaveConfig");
    /// </code>
    /// </example>
    public static IHostApplicationBuilder AddSurgewave(
        this IHostApplicationBuilder builder,
        string configurationSectionName)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(configurationSectionName);

        var section = builder.Configuration.GetSection(configurationSectionName);
        builder.Services.Configure<SurgewaveOptions>(section);
        builder.Services.AddSurgewaveCore();

        return builder;
    }

    /// <summary>
    /// Adds a Surgewave broker to the host with configuration action.
    /// </summary>
    /// <param name="builder">The host application builder.</param>
    /// <param name="configure">Action to configure Surgewave options.</param>
    /// <example>
    /// <code>
    /// var builder = WebApplication.CreateBuilder(args);
    /// builder.AddSurgewave(options =>
    /// {
    ///     options.Port = 9092;
    ///     options.Storage = "ZeroCopyWal";
    ///     options.DataDirectory = "/var/surgewave/data";
    /// });
    /// </code>
    /// </example>
    public static IHostApplicationBuilder AddSurgewave(
        this IHostApplicationBuilder builder,
        Action<SurgewaveOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.Services.Configure(configure);
        builder.Services.AddSurgewaveCore();

        return builder;
    }

    /// <summary>
    /// Adds a Surgewave broker to the host with configuration from section and additional configuration action.
    /// </summary>
    /// <param name="builder">The host application builder.</param>
    /// <param name="configurationSectionName">The configuration section name.</param>
    /// <param name="configure">Additional configuration action (applied after section binding).</param>
    public static IHostApplicationBuilder AddSurgewave(
        this IHostApplicationBuilder builder,
        string configurationSectionName,
        Action<SurgewaveOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(configurationSectionName);
        ArgumentNullException.ThrowIfNull(configure);

        var section = builder.Configuration.GetSection(configurationSectionName);
        builder.Services.Configure<SurgewaveOptions>(section);
        builder.Services.PostConfigure(configure);
        builder.Services.AddSurgewaveCore();

        return builder;
    }

    /// <summary>
    /// Adds a broker configured as the broker application is (#206): every setting of its section <c>Surgewave</c>, by
    /// the same names, from a section this host names — SASL users, the certificate of TLS, further listeners, the
    /// cluster and its controller quorum.
    /// </summary>
    /// <remarks>
    /// Nothing listens on a default port: a port the section does not name is a free one, on the loopback address. The
    /// broker's data is in <c>DataDirectory</c>, and kept; without one it is temporary. See
    /// <see cref="AddSurgewaveBroker(IHealthChecksBuilder, string)"/> for the readiness of the broker.
    /// </remarks>
    /// <param name="builder">The host application builder.</param>
    /// <param name="configurationSectionName">The configuration section with the broker's settings.</param>
    /// <param name="configure">What the host sets itself, over the section: a storage engine, for one.</param>
    public static IHostApplicationBuilder AddSurgewaveBroker(
        this IHostApplicationBuilder builder,
        string configurationSectionName,
        Action<SurgewaveRuntimeBuilder>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(configurationSectionName);

        builder.Services.AddSurgewaveCore(services =>
        {
            var runtime = SurgewaveRuntime.CreateBuilder()
                .WithConfiguration(services.GetRequiredService<IConfiguration>().GetSection(configurationSectionName));
            configure?.Invoke(runtime);
            return runtime.WithLogging(services.GetRequiredService<ILoggerFactory>()).Build();
        });

        return builder;
    }

    /// <summary>
    /// Adds the readiness of the broker of this host to its health checks: healthy while it answers clients. A broker of
    /// a cluster is not before it has caught up with the metadata log, for which a majority of the voters has to run,
    /// and not while it is fenced or cut off from the controller.
    /// </summary>
    /// <param name="builder">The host's health checks.</param>
    /// <param name="name">The name of the check.</param>
    public static IHealthChecksBuilder AddSurgewaveBroker(this IHealthChecksBuilder builder, string name = "surgewave")
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddCheck<SurgewaveBrokerHealthCheck>(name, tags: ["ready"]);
    }

    /// <summary>
    /// Adds Surgewave core services to the service collection.
    /// </summary>
    /// <param name="services">The host's services.</param>
    /// <param name="options">The broker to run; the one <see cref="SurgewaveOptions"/> describes when null.</param>
    private static IServiceCollection AddSurgewaveCore(
        this IServiceCollection services, Func<IServiceProvider, SurgewaveRuntimeOptions>? options = null)
    {
        // Only add once
        if (services.Any(s => s.ServiceType == typeof(SurgewaveBrokerHostedService)))
        {
            return services;
        }

        // Register the hosted service that manages broker lifecycle
        services.AddSingleton(sp => new SurgewaveBrokerHostedService(
            options is null ? () => SurgewaveBrokerHostedService.MapToRuntimeOptions(
                sp.GetRequiredService<IOptions<SurgewaveOptions>>().Value, sp.GetRequiredService<ILoggerFactory>()) : () => options(sp),
            sp.GetRequiredService<ILogger<SurgewaveBrokerHostedService>>()));
        services.AddHostedService(sp => sp.GetRequiredService<SurgewaveBrokerHostedService>());

        // Register SurgewaveRuntime as a singleton (created by hosted service)
        services.AddSingleton(sp => sp.GetRequiredService<SurgewaveBrokerHostedService>().Surgewave
            ?? throw new InvalidOperationException("Surgewave broker has not been started yet."));

        // Register LogManager for direct access
        services.AddSingleton(sp => sp.GetRequiredService<SurgewaveRuntime>().LogManager);

        return services;
    }
}

/// <summary>
/// Hosted service that manages the Surgewave broker lifecycle.
/// </summary>
internal sealed class SurgewaveBrokerHostedService : IHostedService, IAsyncDisposable
{
    private readonly Func<SurgewaveRuntimeOptions> _options;
    private readonly ILogger<SurgewaveBrokerHostedService> _logger;
    private SurgewaveRuntime? _surgewave;

    public SurgewaveBrokerHostedService(
        Func<SurgewaveRuntimeOptions> options,
        ILogger<SurgewaveBrokerHostedService> logger)
    {
        _options = options;
        _logger = logger;
    }

    /// <summary>
    /// The running Surgewave broker instance.
    /// </summary>
    public SurgewaveRuntime? Surgewave => _surgewave;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var options = _options();

        _logger.LogInformation(
            "Starting Surgewave broker on {Host}:{Port} with {Storage} storage",
            options.Host, options.Port, options.StorageEngine);

        _surgewave = await options.StartAsync(cancellationToken);

        _logger.LogInformation(
            "Surgewave broker started successfully at {BootstrapServers}",
            _surgewave.BootstrapServers);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_surgewave != null)
        {
            _logger.LogInformation("Stopping Surgewave broker...");
            await _surgewave.DisposeAsync();
            _surgewave = null;
            _logger.LogInformation("Surgewave broker stopped.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_surgewave != null)
        {
            await _surgewave.DisposeAsync();
            _surgewave = null;
        }
    }

    internal static SurgewaveRuntimeOptions MapToRuntimeOptions(SurgewaveOptions options, ILoggerFactory loggerFactory)
    {
        var builder = SurgewaveRuntime.CreateBuilder();
        if (!options.UsesTemporaryDirectory)
            builder.WithDataDirectory(options.DataDirectory ?? "");
        if (options.Cluster is { Enabled: true } cluster)
        {
            builder
                .WithCluster(cluster.Nodes)
                .WithControllerQuorum(string.Join(',', cluster.ControllerQuorumVoters))
                .WithReplicationPort(cluster.ReplicationPort);
        }

        return builder
            .WithHost(options.Host)
            .WithPort(options.Port)
            .WithBrokerId(options.BrokerId)
            .WithStorageEngine(options.GetStorageEngine())
            .WithAutoCreateTopics(options.AutoCreateTopics)
            .WithPartitions(options.Topics.DefaultPartitions)
            .WithReplicationFactor(options.Topics.DefaultReplicationFactor)
            .WithRetentionHours(options.Retention.Hours)
            .WithRetentionBytes(options.Retention.Bytes)
            .WithClusterId(options.Cluster?.ClusterId)
            .WithRack(options.Cluster?.Rack)
            .WithCleanup(options.UsesTemporaryDirectory) // Only a temporary directory; a data directory is the operator's
            .WithLogging(loggerFactory)
            .Build();
    }
}
