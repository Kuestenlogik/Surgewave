using System.Net;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.Hosting;
using Kuestenlogik.Surgewave.Broker.Plugins;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Packaging.Hosting;
using Kuestenlogik.Surgewave.Runtime;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>The gRPC and REST API of the broker application, for a broker in the process of its host (#206).</summary>
public static class EmbeddedHttpApiExtensions
{
    /// <summary>
    /// Serves the broker's gRPC and REST API beside its client port, on the broker's host address:
    /// <see cref="SurgewaveRuntime.RestAddress"/> and <see cref="SurgewaveRuntime.GrpcAddress"/> say where. Without this call
    /// an embedded broker serves neither.
    /// </summary>
    /// <remarks>
    /// The endpoints and their rules are those of the broker application, <c>Security:RestApiAuth</c> of the broker's
    /// configuration section included. The Schema Registry, Connect and the plugin endpoints are not among them. The API
    /// needs a controller, so the broker becomes a cluster of one unless it is part of a larger one, and with that listens on
    /// a replication port as well.
    /// <para>
    /// What <paramref name="configure"/> does not say is taken from the broker's configuration section, by the names the
    /// broker application has for it: <c>GrpcPort</c>, <c>GrpcUseTls</c> with <c>GrpcCertificatePath</c>, and
    /// <c>PluginsDirectory</c>.
    /// </para>
    /// </remarks>
    /// <param name="builder">The broker to serve.</param>
    /// <param name="configure">The ports, the certificate and the plugins; free ports, no TLS and no plugins without it.</param>
    public static SurgewaveRuntimeBuilder WithHttpApi(this SurgewaveRuntimeBuilder builder, Action<EmbeddedHttpApiOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var options = new EmbeddedHttpApiOptions();
        configure?.Invoke(options);
        return builder.WithHttpHost((services, config, configuration, loggers) =>
            new EmbeddedHttpHost(options, services, config, configuration, loggers));
    }
}

/// <summary>Where an embedded broker serves its gRPC and REST API.</summary>
public sealed class EmbeddedHttpApiOptions
{
    /// <summary>
    /// The port of REST and the health probes, and with a certificate of gRPC as well; 0 for a free one. Default null: the
    /// section's <c>GrpcPort</c>, or a free one where it names none.
    /// </summary>
    public int? Port { get; set; }

    /// <summary>
    /// The port of gRPC without <see cref="Certificate"/>: it needs HTTP/2, which an endpoint without TLS serves only alone.
    /// Default 0, a free one. Without effect with a certificate.
    /// </summary>
    public int GrpcPort { get; set; }

    /// <summary>
    /// The certificate, with its private key, to serve both over TLS with. Default null: that of the section, where it sets
    /// <c>GrpcUseTls</c>, or else no TLS.
    /// </summary>
    public X509Certificate2? Certificate { get; set; }

    /// <summary>
    /// The directory of the installed plugins, one directory with a <c>plugin.json</c> for each: protocols, storage engines
    /// and broker plugins, enabled by their settings as in the broker application. Default null: the section's
    /// <c>PluginsDirectory</c>, or none.
    /// </summary>
    /// <remarks>
    /// Only what these plugins bring is activated, whatever else the process has loaded. The directory holds code this
    /// process runs.
    /// </remarks>
    public string? PluginsDirectory { get; set; }
}

/// <summary>
/// A web application of the broker's own. It reads no configuration of the process — a host's <c>Kestrel</c> or <c>urls</c>
/// setting is meant for the host — and its container is the broker's.
/// </summary>
internal sealed class EmbeddedHttpHost : IBrokerHttpHost
{
    // The runtime offers Kafka itself, as WithoutKafka and Kafka:Enabled say; a second handler would answer beside it.
    private const string KafkaFeature = "Surgewave.Protocol.Kafka";

    private readonly BrokerConfig _config;
    private readonly int _restPort;
    private readonly int _grpcPort;
    private readonly X509Certificate2? _certificate;
    private readonly X509Certificate2? _ownCertificate;
    private readonly ILogger _logger;
    private readonly IReadOnlyList<IProtocolPlugin> _protocols = [];
    private readonly IReadOnlyList<IBrokerPlugin> _plugins = [];
    private readonly WebApplication _app;

    public EmbeddedHttpHost(EmbeddedHttpApiOptions options, IServiceCollection services, BrokerConfig config, IConfiguration configuration, ILoggerFactory loggerFactory)
    {
        _config = config;
        _logger = loggerFactory.CreateLogger<EmbeddedHttpHost>();
        var section = configuration.GetSection(BrokerConfig.SectionName);
        _restPort = options.Port ?? section.GetValue(nameof(BrokerConfig.GrpcPort), defaultValue: 0);
        _grpcPort = options.GrpcPort;
        if (_restPort != 0)
            config.GrpcPort = _restPort;
        if (options.Certificate is null && config.GrpcUseTls)
            _ownCertificate = CertificateOf(config);
        _certificate = options.Certificate ?? _ownCertificate;

        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.Configuration.AddConfiguration(configuration);
        builder.WebHost.UseKestrelCore().ConfigureKestrel(Listen);
        builder.Services.AddRouting();

        // Ahead of the broker's own services, as in the broker application.
        if ((options.PluginsDirectory ?? section["PluginsDirectory"]) is { Length: > 0 } directory)
            (_protocols, _plugins) = Activate(directory, builder);

        foreach (var service in services)
            builder.Services.Add(service);
        builder.Services.AddSurgewaveBrokerApi(configuration);
        _app = builder.Build();
    }

    public IServiceProvider Services => _app.Services;

    public Uri? RestAddress { get; private set; }

    public Uri? GrpcAddress { get; private set; }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _app.UseSurgewaveBrokerApi();
        _app.MapSurgewaveBrokerApi();
        BrokerPluginActivator.ConfigureProtocols(_app, _app.Services, _protocols);
        await BrokerPluginActivator.ConfigureBrokerPluginsAsync(_app, _app.Services, _plugins).ConfigureAwait(false);
        await _app.StartAsync(cancellationToken).ConfigureAwait(false);

        // In the order they were bound in: REST first.
        var addresses = _app.Services.GetRequiredService<IServer>().Features.GetRequiredFeature<IServerAddressesFeature>().Addresses;
        var bound = addresses.Select(BindingAddress.Parse).ToList();
        RestAddress = Reachable(bound[0]);
        GrpcAddress = Reachable(bound[^1]);
        // What the broker tells of itself, where the port was free to choose.
        _config.GrpcPort = RestAddress.Port;
    }

    public async Task StopAsync()
    {
        await _app.StopAsync().ConfigureAwait(false);
        await BrokerPluginActivator.DisposeBrokerPluginsAsync(_plugins, _logger).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await _app.DisposeAsync().ConfigureAwait(false);
        _ownCertificate?.Dispose();
    }

    private (IReadOnlyList<IProtocolPlugin> Protocols, IReadOnlyList<IBrokerPlugin> Plugins) Activate(string directory, WebApplicationBuilder builder)
    {
        if (!Directory.Exists(directory))
            throw new DirectoryNotFoundException($"The plugins directory '{directory}' of the embedded broker does not exist.");

        // The settings a plugin brings, under those of the host.
        builder.Configuration.AddPluginDefaults(Path.GetFullPath(directory), reloadOnChange: false);
        // What the broker application's host registers and a plugin may ask for.
        builder.Services.AddHttpClient();
        builder.Services.AddSingleton(Options.Create(_config));

        foreach (var engine in BrokerPluginActivator.DiscoverIn<IStorageEnginePlugin>(directory, _logger))
            builder.Services.AddSingleton(engine);
        var protocols = BrokerPluginActivator.DiscoverIn<IProtocolPlugin>(directory).Where(p => p.FeatureId != KafkaFeature).ToList();
        var plugins = BrokerPluginActivator.DiscoverIn<IBrokerPlugin>(directory);
        var license = LicenseProviderDiscovery.Discover(builder.Services, builder.Configuration, _logger);
        return (
            BrokerPluginActivator.ActivateProtocols(builder.Services, builder.Configuration, protocols, _logger),
            BrokerPluginActivator.ActivatePlugins(builder.Services, builder.Configuration, plugins, license, _logger));
    }

    private static X509Certificate2 CertificateOf(BrokerConfig config)
    {
        // The broker application falls back to the development certificate of ASP.NET Core.
        if (config.GrpcCertificatePath is not { Length: > 0 } path)
            throw new InvalidOperationException("GrpcUseTls is set for an embedded broker without a GrpcCertificatePath.");
        if (config.GrpcCertificateKeyPath is not { Length: > 0 } keyPath)
            return X509CertificateLoader.LoadPkcs12FromFile(path, config.GrpcCertificatePassword);

        using var pem = string.IsNullOrEmpty(config.GrpcCertificatePassword)
            ? X509Certificate2.CreateFromPemFile(path, keyPath)
            : X509Certificate2.CreateFromEncryptedPemFile(path, config.GrpcCertificatePassword, keyPath);
        // Schannel takes no ephemeral key, which is what a PEM file gives.
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), password: null);
    }

    private void Listen(KestrelServerOptions kestrel)
    {
        var address = BindAddress();
        if (_certificate is { } certificate)
        {
            kestrel.Listen(address, _restPort, listen => listen.UseHttps(certificate));
            return;
        }

        kestrel.Listen(address, _restPort, listen => listen.Protocols = HttpProtocols.Http1);
        kestrel.Listen(address, _grpcPort, listen => listen.Protocols = HttpProtocols.Http2);
    }

    // As the client listener: a broker only its own machine reaches is not to be managed from another one.
    private IPAddress BindAddress()
    {
        if (IPAddress.TryParse(_config.Host, out var address))
            return address;
        if (_config.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            return IPAddress.Loopback;
        return _config.EnableDualMode ? IPAddress.IPv6Any : IPAddress.Any;
    }

    // Every interface is no address to call; the broker's name is, or this machine where it has none.
    private Uri Reachable(BindingAddress bound)
    {
        var host = IPAddress.TryParse(_config.Host, out var address) && (address.Equals(IPAddress.Any) || address.Equals(IPAddress.IPv6Any))
            ? "localhost"
            : _config.Host;
        return new UriBuilder(bound.Scheme, host, bound.Port).Uri;
    }
}
