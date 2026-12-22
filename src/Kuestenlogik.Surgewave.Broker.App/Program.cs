using Kuestenlogik.Surgewave.Broker.Lifecycle;
using Kuestenlogik.Surgewave.Broker.Coordination;
using System.Runtime;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.Plugins;
using Kuestenlogik.Surgewave.Plugins.Packaging;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Broker.KeyValue;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Broker.Startup;
using Kuestenlogik.Surgewave.Broker.Configuration;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Queue;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Broker.Security.OAuthBearer;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.AutoTuning;
using Kuestenlogik.Surgewave.Broker.CruiseControl;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Schema.Registry;
using Kuestenlogik.Surgewave.Schema.Registry.Evolution;
using Kuestenlogik.Surgewave.Schema.Registry.Handlers;
using Kuestenlogik.Surgewave.Schema.Registry.Inference;
using Kuestenlogik.Surgewave.Schema.Registry.Linking;
using Kuestenlogik.Surgewave.Connect;
using Kuestenlogik.Surgewave.Connect.Pipelines;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Packaging.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Options;
using Grpc.Core;
using Kuestenlogik.Surgewave.Core.Telemetry;
using Kuestenlogik.Surgewave.Api.GraphQL;
// Enterprise plugin: Kuestenlogik.Surgewave.Replication
using Kuestenlogik.Surgewave.Clustering.Upgrades;
using Kuestenlogik.Surgewave.Wasm;
using Kuestenlogik.Surgewave.Broker.IntentConfig;
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Plugins.Licensing;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

// `surgewave-broker health [ready|live]` asks the broker already running in this container and exits: what a
// container health check runs, the image holding no HTTP client.
if (args is [Kuestenlogik.Surgewave.Broker.Health.HealthProbe.Verb, ..])
    return await Kuestenlogik.Surgewave.Broker.Health.HealthProbe.RunAsync(args[1..], Console.Out);

// As a Windows service the broker is started in the system directory and reads its appsettings.json where it is
// installed; and it answers the service control manager, which takes a service that does not for one that failed to
// start (#279). Started any other way both are as they were: the content root is the working directory, or what
// DOTNET_CONTENTROOT names, as the systemd unit does.
var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = WindowsServiceHelpers.IsWindowsService() ? AppContext.BaseDirectory : null,
});
builder.Services.AddWindowsService(options => options.ServiceName = "SurgewaveBroker");

// --- Plugin defaults layering ---
// Each installed plugin may ship a default-settings file next to its DLLs (the
// filename is whatever the plugin's plugin.json manifest declares via pluginSettings,
// defaulting to "pluginsettings.json"). They get layered in as the LOWEST-priority
// sources so plugin defaults take effect only when the user has not overridden them:
//
//   tier 1 (lowest)  — plugin defaults from plugins/<id>/<settings-file>   (this call)
//   tier 2           — broker appsettings.json + appsettings.{Env}.json    (already added)
//   tier 3 (highest) — environment variables + command-line args           (already added)
//
// Kafka properties, where Surgewave:Kafka:PropertiesFile or Surgewave:Kafka:Properties names any, are translated into
// the same Surgewave:... settings and go between tier 2 and 3 (#70). Before everything that reads the configuration.
var kafkaProperties = builder.Configuration.AddKafkaProperties();

// Data location, resolved once for the whole process (#158). Configuration wins
// over the environment because it already layers appsettings, environment and
// command line; SurgewaveDataRoot falls back to SURGEWAVE_DATA_DIR /
// SURGEWAVE_INSTANCE for anything that runs before configuration exists.
//
// Surgewave:Instance separates several brokers on one machine. It is not the
// cluster id: two nodes of the same cluster on one host share that, and they are
// precisely the pair that must not share a data directory.
SurgewaveDataRoot.Configure(
    builder.Configuration["Surgewave:DataDirectory"],
    builder.Configuration["Surgewave:Instance"]);

// Where plugins are read from. An explicit Surgewave:PluginsDirectory means that
// directory and nothing else — a container mounting one directory wants exactly
// that. Otherwise: installation, then machine state, then this user, with a
// plugin id found later replacing the same id found earlier.
//
// Surgewave:Plugins:AllowUserScope=false drops the per-user directory. A plugin
// there is code this process runs that an unprivileged account was able to put
// on disk — the machine scope needs elevation, a home directory does not — so an
// administrator deploying a broker as a service can refuse it. The setting only
// binds someone who does not start the process: anyone who does can set it, or
// point Surgewave:PluginsDirectory wherever they like. It therefore belongs in
// the installation's appsettings.json or in machine-scope configuration.
var allowUserScopePlugins = builder.Configuration.GetValue("Surgewave:Plugins:AllowUserScope", true);
var pluginSearchOrder = SurgewavePluginDirectories.SearchOrder(
    builder.Configuration["Surgewave:PluginsDirectory"],
    allowUserScopePlugins);

// The directory writes go to, and the one whose plugin default settings are
// layered in. The last entry is the most specific, which is the one an operator
// or developer most recently chose.
var brokerPluginsDir = pluginSearchOrder[^1];

// Before any Discover<T>(): the storage-engine lookup further down is already one,
// and it would otherwise load from the default order while the rest of the host
// used the configured one. Host logging does not exist this early, so the
// directories are handed over now and the logger follows once there is one —
// EnsurePluginsLoaded re-evaluates on every discovery, so nothing is lost by
// attaching it late.
BrokerPluginActivator.ConfigureDirectories(pluginSearchOrder);

builder.Configuration.AddPluginDefaults(brokerPluginsDir);

// Signer verifier used by the plugin upload endpoint. Registry is a singleton over the
// plugins dir so AssemblyLoadContexts stay alive for the life of the host; the ISppSigner
// itself is rebuilt lazily from Surgewave:Plugins:Signer config.
builder.Services.AddSurgewavePluginSigner(builder.Configuration, brokerPluginsDir);

// --- Licensing ---
// Licensing: discover ILicenseProvider from loaded assemblies (e.g., Surgewave.Licensing).
// Must run before plugin activation so enterprise features can be gated.
// Without a provider, the broker runs as Community Edition.
var license = LicenseProviderDiscovery.Discover(builder.Services, builder.Configuration);

// Configure GC for low latency - reduces P99 latency spikes from GC pauses
// This is done early before most allocations occur
// Read from config if available, otherwise use SustainedLowLatency as default
var gcLatencyMode = builder.Configuration.GetValue("Surgewave:Gc:LatencyMode", "SustainedLowLatency");
GCSettings.LatencyMode = gcLatencyMode switch
{
    "LowLatency" => GCLatencyMode.LowLatency,
    "SustainedLowLatency" => GCLatencyMode.SustainedLowLatency,
    "Batch" => GCLatencyMode.Batch,
    "NoGCRegion" => GCLatencyMode.NoGCRegion,
    _ => GCLatencyMode.Interactive
};

// Bind configuration from appsettings.json
builder.Services.Configure<BrokerConfig>(
    builder.Configuration.GetSection(BrokerConfig.SectionName));

// HttpClient factory — used by OAUTHBEARER JWKS refresh and any future
// outbound HTTP path. The factory manages handler lifetime so we don't
// fall foul of socket exhaustion (the well-known HttpClient gotcha).
builder.Services.AddHttpClient();


// KIP-714 client telemetry ingestor — singleton so its Meter lives for
// the broker's lifetime and DI handles Dispose on shutdown.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Telemetry.LoggingTelemetryIngestor>();
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Telemetry.ITelemetryIngestor>(sp =>
    sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Telemetry.LoggingTelemetryIngestor>());

// Surgewave:GrpcUseTls decides the scheme and the protocols of the two Kestrel endpoints, whatever their URLs are
// written with: false alone yields cleartext, true HTTPS with Surgewave:GrpcCertificatePath on both (#276).
Kuestenlogik.Surgewave.Broker.Hosting.BrokerEndpoints.Apply(builder.Configuration);

// Register BrokerConfig as singleton for direct injection
builder.Services.AddSingleton(sp =>
    sp.GetRequiredService<IOptions<BrokerConfig>>().Value);

// Register log segment factory based on storage engine.
// Community engines (File, Memory, ZeroCopy*) are built-in.
// Enterprise engines (Arrow, DuckDb, Parquet, NvmeDirect) are discovered via IStorageEnginePlugin.
builder.Services.AddSingleton<ILogSegmentFactory>(sp =>
{
    var config = sp.GetRequiredService<BrokerConfig>();
    var engineName = config.StorageEngine;

    // Built-in community storage engines (case-insensitive)
    ILogSegmentFactory? factory = engineName switch
    {
        _ when string.Equals(engineName, StorageEngines.Memory, StringComparison.OrdinalIgnoreCase) => new MemoryLogSegmentFactory(),
        _ when string.Equals(engineName, StorageEngines.File, StringComparison.OrdinalIgnoreCase) => FileLogSegmentFactory.Create(useMmap: true),
        _ when string.Equals(engineName, StorageEngines.ZeroCopyWal, StringComparison.OrdinalIgnoreCase) => FileLogSegmentFactory.Create(useMmap: true),
        _ when string.Equals(engineName, StorageEngines.ZeroCopyMemory, StringComparison.OrdinalIgnoreCase) => ZeroCopyMemoryLogSegmentFactory.Create(),
        _ => null
    };

    if (factory is not null)
        return factory;

    // Try plugin-provided storage engines (Arrow, DuckDb, Parquet, NvmeDirect)
    var storagePlugins = BrokerPluginActivator.Discover<IStorageEnginePlugin>();
    var match = storagePlugins.FirstOrDefault(p =>
        p.SupportedModes.Any(m => m.Equals(engineName, StringComparison.OrdinalIgnoreCase)));

    if (match is not null)
        return match.CreateFactory(engineName, builder.Configuration);

    throw new InvalidOperationException(
        $"Storage engine '{engineName}' requires a storage engine plugin. " +
        $"Install the corresponding .swpkg package to the plugins directory.");
});

// Shared log manager for both protocols
builder.Services.AddSingleton(sp =>
{
    var config = sp.GetRequiredService<BrokerConfig>();
    var segmentFactory = sp.GetRequiredService<ILogSegmentFactory>();
    var retentionPolicy = new RetentionPolicy
    {
        RetentionHours = config.LogRetentionHours,
        RetentionBytes = config.LogRetentionBytes
    };
    // The metadata log is the source of truth for topics (#163 step 3), so nothing is
    // persisted alongside it. A second store would be a second answer to the same question.
    return new LogManager(config.DataDirectory, segmentFactory, retentionPolicy: retentionPolicy, persistTopicsToFile: false)
    {
        MaxMessageBytes = () => config.MessageMaxBytes,
    };
});

// Kestrel endpoint configuration from appsettings.json (Kestrel section)
// Dev HTTPS: change Url to "https://*:9093" --— uses .NET dev certificate (dotnet dev-certs https --trust)
// Prod HTTPS: add Certificate:Path + Password to the endpoint
// HTTP/3: set Protocols to "Http1AndHttp2AndHttp3" (requires HTTPS)

builder.Services.AddGrpc().AddJsonTranscoding();
builder.Services.AddGrpcReflection();
builder.Services.AddInnerGrpcCalls();

// gRPC services are registered with late-bound dependencies via holders
builder.Services.AddSingleton(_ => ProducerServiceImplHolder.Instance
    ?? throw new InvalidOperationException("ProducerServiceImpl not initialized"));
builder.Services.AddSingleton(_ => ConsumerServiceImplHolder.Instance
    ?? throw new InvalidOperationException("ConsumerServiceImpl not initialized"));
builder.Services.AddSingleton(_ => TopicServiceImplHolder.Instance
    ?? throw new InvalidOperationException("TopicServiceImpl not initialized"));
builder.Services.AddSingleton(_ => AdminServiceImplHolder.Instance
    ?? throw new InvalidOperationException("AdminServiceImpl not initialized"));
builder.Services.AddSingleton(_ => ConsumerGroupServiceImplHolder.Instance
    ?? throw new InvalidOperationException("ConsumerGroupServiceImpl not initialized"));
builder.Services.AddSingleton(_ => ClusterServiceImplHolder.Instance
    ?? throw new InvalidOperationException("ClusterServiceImpl not initialized"));
builder.Services.AddSingleton(_ => TransactionServiceImplHolder.Instance
    ?? throw new InvalidOperationException("TransactionServiceImpl not initialized"));
builder.Services.AddSingleton(_ => QuotaServiceImplHolder.Instance
    ?? throw new InvalidOperationException("QuotaServiceImpl not initialized"));
builder.Services.AddSingleton(_ => SecurityServiceImplHolder.Instance
    ?? throw new InvalidOperationException("SecurityServiceImpl not initialized"));
builder.Services.AddSingleton(_ => SchemaRegistryServiceImplHolder.Instance
    ?? throw new InvalidOperationException("SchemaRegistryServiceImpl not initialized"));
builder.Services.AddSingleton(_ => ConnectServiceImplHolder.Instance
    ?? throw new InvalidOperationException("ConnectServiceImpl not initialized"));
builder.Services.AddSingleton<ClientListenerSignal>();

// Add health checks
builder.Services.AddHealthChecks()
    // Not ready before the metadata log is applied (#250); the liveness probe runs no check.
    .AddCheck<Kuestenlogik.Surgewave.Broker.Health.MetadataCaughtUpHealthCheck>("metadata");

// JWT auth for the HTTP REST surface (#37). Config-gated (default off) so
// existing deployments keep their open admin API; when enabled, management
// endpoints require a valid bearer token. Reuses the OAuth2 issuer/audience.
var restApiAuthConfig = builder.Configuration
    .GetSection($"{BrokerConfig.SectionName}:Security:RestApiAuth").Get<RestApiAuthConfig>() ?? new RestApiAuthConfig();
var restApiOAuth2Config = builder.Configuration
    .GetSection($"{BrokerConfig.SectionName}:Security:OAuth2").Get<OAuth2Config>() ?? new OAuth2Config();
builder.Services.AddSurgewaveRestApiAuth(restApiAuthConfig, restApiOAuth2Config);

// SQL Query Service
builder.Services.Configure<Kuestenlogik.Surgewave.Broker.Sql.SqlServiceConfig>(
    builder.Configuration.GetSection(Kuestenlogik.Surgewave.Broker.Sql.SqlServiceConfig.SectionName));
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Sql.SurgewaveSqlService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Sql.SurgewaveSqlService>());

// Add Schema Registry if enabled (done early so config is available)
// The actual services will be registered after BrokerConfig is available

// Configure OpenTelemetry
var telemetryConfig = builder.Configuration
    .GetSection(TelemetryConfig.SectionName)
    .Get<TelemetryConfig>() ?? new TelemetryConfig { ServiceName = "Kuestenlogik.Surgewave.Broker" };

// Override with standard OTEL env vars if present
if (Environment.GetEnvironmentVariable("OTEL_EXPORTER_OTLP_ENDPOINT") is { } otlpEndpoint)
{
    telemetryConfig.Otlp.Enabled = true;
    telemetryConfig.Otlp.Endpoint = otlpEndpoint;
}
if (Environment.GetEnvironmentVariable("OTEL_EXPORTER_OTLP_PROTOCOL") is { } otlpProtocol)
{
    telemetryConfig.Otlp.Protocol = otlpProtocol.Equals("http/protobuf", StringComparison.OrdinalIgnoreCase)
        ? "HttpProtobuf" : "Grpc";
}

var otelBuilder = builder.Services.AddOpenTelemetry()
    .ConfigureResource(resource => resource
        .AddService(
            serviceName: telemetryConfig.ServiceName,
            serviceVersion: telemetryConfig.ServiceVersion)
        .AddAttributes(new Dictionary<string, object>
        {
            ["deployment.environment"] = builder.Environment.EnvironmentName
        }));

// Configure Metrics
otelBuilder.WithMetrics(metrics =>
{
    metrics
        .AddMeter(BrokerMetrics.MeterName)
        .AddAspNetCoreInstrumentation();

    if (telemetryConfig.Prometheus.Enabled)
    {
        metrics.AddPrometheusExporter();
    }

    if (telemetryConfig.Otlp.Enabled)
    {
        metrics.AddOtlpExporter(options =>
        {
            options.Endpoint = new Uri(telemetryConfig.Otlp.Endpoint);
            options.Protocol = telemetryConfig.Otlp.Protocol.Equals("HttpProtobuf", StringComparison.OrdinalIgnoreCase)
                ? OtlpExportProtocol.HttpProtobuf
                : OtlpExportProtocol.Grpc;
            options.TimeoutMilliseconds = telemetryConfig.Otlp.TimeoutMs;
            if (!string.IsNullOrEmpty(telemetryConfig.Otlp.Headers))
            {
                options.Headers = telemetryConfig.Otlp.Headers;
            }
        });
    }
});

// Configure Tracing
otelBuilder.WithTracing(tracing =>
{
    if (telemetryConfig.Tracing.SamplingRatio < 1.0)
    {
        tracing.SetSampler(new TraceIdRatioBasedSampler(telemetryConfig.Tracing.SamplingRatio));
    }

    tracing.AddSource(BrokerMetrics.ActivitySourceName);

    if (telemetryConfig.Tracing.IncludeAspNetCore)
    {
        tracing.AddAspNetCoreInstrumentation(options => options.RecordException = true);
    }

    if (telemetryConfig.Otlp.Enabled)
    {
        tracing.AddOtlpExporter(options =>
        {
            options.Endpoint = new Uri(telemetryConfig.Otlp.Endpoint);
            options.Protocol = telemetryConfig.Otlp.Protocol.Equals("HttpProtobuf", StringComparison.OrdinalIgnoreCase)
                ? OtlpExportProtocol.HttpProtobuf
                : OtlpExportProtocol.Grpc;
            options.TimeoutMilliseconds = telemetryConfig.Otlp.TimeoutMs;
            if (!string.IsNullOrEmpty(telemetryConfig.Otlp.Headers))
            {
                options.Headers = telemetryConfig.Otlp.Headers;
            }
        });
    }
});

// Connect + Pipeline Orchestration: now activated as an IBrokerPlugin
// (SurgewaveConnectBrokerPlugin) via BrokerPluginActivator.

// Schema Registry: now activated as an IBrokerPlugin (SurgewaveSchemaRegistryBrokerPlugin) via
// BrokerPluginActivator.ActivatePlugins + ConfigureBrokerPlugins. The plugin's
// ConfigureServices() registers all schema store + handlers + inference + evolution +
// migration + linking services, and Configure() wires the gRPC holder + maps endpoints.

// ── Protocol Plugins (IProtocolPlugin discovery) ─────────────────────────────
// Scans loaded assemblies for IProtocolPlugin implementations (MQTT, WebSocket, AMQP, etc.)
//
// The activator swallows a plugin whose ConfigureServices throws and reports it through its optional
// logger — so calling it without one turned "the Kafka plugin failed to start" into "no Kafka plugin
// installed", complete with a warning telling the operator to install what is already installed
// (#61). Host logging is not configured this early, hence the throwaway bootstrap factory.
IReadOnlyList<IProtocolPlugin> activatedProtocols;
IReadOnlyList<IBrokerPlugin> activatedPlugins;
using (var bootstrapLoggerFactory = LoggerFactory.Create(logging => logging.AddSimpleConsole()))
{
    var pluginActivationLogger = bootstrapLoggerFactory.CreateLogger("Surgewave.Plugins.Activation");

    activatedProtocols = BrokerPluginActivator.ActivateProtocols(
        builder.Services, builder.Configuration, pluginActivationLogger);

    // --- Enterprise Broker Plugins (IBrokerPlugin discovery) ---
    // Scans loaded assemblies for IBrokerPlugin implementations, checks config + license,
    // and calls ConfigureServices on each enabled plugin. Replaces per-feature if-blocks.
    // Same directories as above. Loading used to read plugins/ next to the
    // executable and nothing else, so Surgewave:PluginsDirectory changed a plugin's
    // settings without changing which plugins existed. This second call exists only
    // to attach the logger, so a plugin installed in two scopes reports which copy
    // won instead of one of them vanishing silently.
    BrokerPluginActivator.ConfigureDirectories(pluginSearchOrder, pluginActivationLogger);

    if (!allowUserScopePlugins)
    {
        // Say it out loud: a plugin sitting in the user directory would otherwise
        // simply not appear, which is the kind of silence that produced #157.
        pluginActivationLogger.LogInformation(
            "User-scope plugins are disabled (Surgewave:Plugins:AllowUserScope=false); "
            + "only {Directories} are searched", string.Join(", ", pluginSearchOrder));
    }

    activatedPlugins = BrokerPluginActivator.ActivatePlugins(
        builder.Services, builder.Configuration, license, pluginActivationLogger);
}

// Whether the broker actually speaks Kafka: the plugin has to be present AND enabled. Shipping
// Protocol.Kafka as a plugins/ artefact means the assembly can simply be absent, in which case the
// config flag says nothing about what the listener does (#61). FeatureId matches the one the Kafka
// plugin declares for itself — the broker host names no Kafka type (#59).
var kafkaProtocolActive = activatedProtocols.Any(p => p.FeatureId == "Surgewave.Protocol.Kafka");

var activatedFeatures = new HashSet<string>(activatedPlugins.Select(p => p.FeatureId));

// Add QueueView semantics (always-on; provides RabbitMQ-style visibility timeouts)
{
    var queueViewConfig = new QueueViewConfig();
    builder.Configuration.GetSection(QueueViewConfig.SectionName).Bind(queueViewConfig);
    builder.Services.AddSingleton(queueViewConfig);
    builder.Services.AddSingleton<QueueViewManager>();
    builder.Services.AddSingleton<IQueueViewManager>(sp => sp.GetRequiredService<QueueViewManager>());
}

// Add AMQP 0.9.1 protocol adapter (disabled by default --— enable via Surgewave:Amqp:Enabled=true)

// Register core broker singletons into DI so IBrokerPlugin implementations can
// resolve them in their Configure() phase. This is the incremental DI-migration:
// the objects are still used as local variables below (via GetRequiredService), but
// plugins no longer need Program.cs locals passed in as constructor args.
builder.Services.AddSingleton<BrokerMetrics>();
builder.Services.AddSingleton<ClusterState>();
// Singleton, because it persists cluster.id to disk — two instances
// would race on the same file.
builder.Services.AddSingleton(sp => new ClusterIdManager(
    sp.GetRequiredService<ClusteringConfig>(), sp.GetRequiredService<ILogger<ClusterIdManager>>()));

// #60 Inc6b — the shared cluster-membership authority (broker registration epochs + fencing),
// driven by the native inter-broker receive server and the native lifecycle loop.
// With the configured dwell: left to the container, a fenced broker was unfenced by its next heartbeat whatever
// the configuration said (#325).
builder.Services.AddSingleton(sp => new ClusterMembershipService(
    sp.GetRequiredService<ClusterIdManager>(), sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<ILogger<ClusterMembershipService>>(),
    minFencedDwell: TimeSpan.FromMilliseconds(sp.GetRequiredService<ClusteringConfig>().NativeMinFencedDwellMs)));

// Broker-side observability — a single channel-multiplexer that
// lets in-process consumers (Bowire's surgewave://embedded tap is the
// reference one) subscribe to pipeline events. Registered once as
// the concrete type and re-exposed as the public interface so
// pipeline code can call .Publish() directly while external
// consumers only see ObserveAsync().
// Config-driven: Surgewave:Observability:Enabled=false skips registration entirely so the
// hot-path `_observability?.HasSubscribers == true` check short-circuits on null. When
// enabled, SurgewaveBrokerObservability is registered as both the concrete publisher-facing
// type and the consumer-facing interface.
Kuestenlogik.Surgewave.Core.Observability.SurgewaveObservabilityExtensions.AddSurgewaveBrokerObservability(
    builder.Services, builder.Configuration);
builder.Services.AddSingleton(sp => new DynamicBrokerConfig(
    sp.GetRequiredService<BrokerConfig>(),
    sp.GetRequiredService<ILogger<DynamicBrokerConfig>>()));

// Clustering + reassignment chain — registered as DI factory singletons so they
// resolve lazily (after app.Build) and IBrokerPlugin.Configure() can depend on them.
builder.Services.AddSingleton(sp =>
{
    var c = sp.GetRequiredService<BrokerConfig>();
    return ClusteringConfig.Create(
        brokerId: c.BrokerId, host: c.Host, port: c.Port, rack: c.Rack,
        clusterId: c.ClusterId, dataDirectory: c.DataDirectory,
        clusterNodes: c.ClusterNodes, replicationPort: c.ReplicationPort,
        minInSyncReplicas: c.MinInSyncReplicas,
        allowAutoLeaderRebalance: c.AllowAutoLeaderRebalance,
        leaderImbalanceCheckIntervalSeconds: c.LeaderImbalanceCheckIntervalSeconds,
        controlledShutdownMaxRetries: c.ControlledShutdownMaxRetries,
        heartbeatIntervalMs: c.HeartbeatIntervalMs,
        heartbeatTimeoutMs: c.HeartbeatTimeoutMs,
        maxHeartbeatFailures: c.MaxHeartbeatFailures,
        raftDataDirectory: c.RaftDataDirectory,
        raftElectionTimeoutMinMs: c.RaftElectionTimeoutMinMs,
        raftElectionTimeoutMaxMs: c.RaftElectionTimeoutMaxMs,
        raftHeartbeatIntervalMs: c.RaftHeartbeatIntervalMs,
        raftPeerDiscoveryTimeoutSeconds: c.RaftPeerDiscoveryTimeoutSeconds,
        autoRebalanceEnabled: c.AutoRebalanceEnabled,
        rebalanceCheckIntervalSeconds: c.RebalanceCheckIntervalSeconds,
        rebalanceImbalanceThreshold: c.RebalanceImbalanceThreshold,
        reassignmentThrottleBytesPerSec: c.ReassignmentThrottleBytesPerSec,
        reassignmentMaxConcurrent: c.ReassignmentMaxConcurrent,
        interBrokerTransport: c.InterBrokerTransport,
        interBrokerCertificatePath: c.InterBrokerCertificatePath,
        interBrokerCertificatePassword: c.InterBrokerCertificatePassword,
        interBrokerCaCertificatePath: c.InterBrokerCaCertificatePath,
        processRoles: c.ProcessRoles,
        controllerQuorumVoters: c.ControllerQuorumVoters,
        offsetsTopicNumPartitions: c.OffsetsTopicNumPartitions,
        offsetsTopicReplicationFactor: c.OffsetsTopicReplicationFactor,
        transactionStateLogNumPartitions: c.TransactionStateLogNumPartitions,
        transactionStateLogReplicationFactor: c.TransactionStateLogReplicationFactor,
        shareStateTopicNumPartitions: c.ShareStateTopicNumPartitions,
        shareStateTopicReplicationFactor: c.ShareStateTopicReplicationFactor,
        replicationBindAddress: c.ReplicationBindAddress,
        brokerSessionTimeoutMs: c.BrokerSessionTimeoutMs,
        brokerMinFencedDwellMs: c.BrokerMinFencedDwellMs,
        raftIsolationTimeoutMs: c.RaftIsolationTimeoutMs,
        raftVoterChangeTimeoutMs: c.RaftVoterChangeTimeoutMs,
        raftSnapshotEntries: c.RaftSnapshotEntries,
        raftSnapshotRetainedEntries: c.RaftSnapshotRetainedEntries,
        raftConnectTimeoutMs: c.RaftConnectTimeoutMs,
        raftRequestTimeoutMs: c.RaftRequestTimeoutMs,
        // The HTTP endpoints too: a broker passes requests for the Connect worker on to the one that runs it (#282).
        clientListeners: [.. c.AdvertisedListeners(), .. Kuestenlogik.Surgewave.Broker.EmbeddedConnect.PeerHttpEndpoints.Advertised(c, builder.Configuration)],
        uncleanLeaderElectionEnable: c.UncleanLeaderElectionEnable);
});
// Inter-broker transport (TCP by default, QUIC when Surgewave:InterBrokerTransport=quic).
// Explicitly invoke both registrations so the module initializers run even if no
// other call site in this assembly forces the TCP/QUIC assemblies to be loaded.
// Idempotent — safe to call repeatedly.
Kuestenlogik.Surgewave.Transport.Tcp.TcpTransportRegistration.Register();
if (OperatingSystem.IsWindows() || OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())
{
    Kuestenlogik.Surgewave.Transport.Quic.QuicTransportRegistration.Register();
}

builder.Services.AddSingleton<Kuestenlogik.Surgewave.Transport.IPeerTransport>(sp =>
{
    var cfg = sp.GetRequiredService<ClusteringConfig>();
    var bootLogger = sp.GetRequiredService<ILogger<Program>>();
    var requested = cfg.InterBrokerTransport;

    // Pre-check QUIC-on-this-host before even entering the factory, so we can
    // emit a precise warning pointing at msquic rather than a generic
    // PlatformNotSupportedException from deep in the listener.
    if (string.Equals(requested, "quic", StringComparison.OrdinalIgnoreCase))
    {
        var quicSupported = (OperatingSystem.IsWindows() || OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())
            && System.Net.Quic.QuicListener.IsSupported
            && System.Net.Quic.QuicConnection.IsSupported;

        if (!quicSupported)
        {
            bootLogger.LogWarning(
                "Surgewave:InterBrokerTransport is set to 'quic' but QUIC is not available on this host. "
                + "Install libmsquic on Linux, or run on Windows 11 / Windows Server 2022+. "
                + "Falling back to TCP — this broker will not participate in a QUIC cluster.");
            requested = "tcp";
        }
        else if (OperatingSystem.IsWindows() || OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())
        {
            // Feed cert config into the static properties the transport uses
            // during connect/listen. When both broker cert and CA are set,
            // mTLS is active and TrustAllCertificates is ignored.
            Kuestenlogik.Surgewave.Transport.Quic.QuicPeerTransport.BrokerCertificatePath = cfg.InterBrokerCertificatePath;
            Kuestenlogik.Surgewave.Transport.Quic.QuicPeerTransport.BrokerCertificatePassword = cfg.InterBrokerCertificatePassword;
            Kuestenlogik.Surgewave.Transport.Quic.QuicPeerTransport.CaCertificatePath = cfg.InterBrokerCaCertificatePath;

            if (Kuestenlogik.Surgewave.Transport.Quic.QuicPeerTransport.HasMutualTlsConfig)
            {
                bootLogger.LogInformation(
                    "QUIC inter-broker mTLS enabled — broker cert: {Cert}, CA: {Ca}",
                    cfg.InterBrokerCertificatePath, cfg.InterBrokerCaCertificatePath);
            }
            else
            {
                bootLogger.LogWarning(
                    "QUIC inter-broker transport is enabled without mTLS. Using TrustAllCertificates "
                    + "as a dev fallback — NEVER run this in production. Configure "
                    + "Surgewave:InterBrokerCertificatePath + InterBrokerCaCertificatePath to enable mTLS.");
                Kuestenlogik.Surgewave.Transport.Quic.QuicPeerTransport.TrustAllCertificates = true;
            }
        }
    }

    var transport = Kuestenlogik.Surgewave.Transport.PeerTransportFactory.CreateWithFallback(requested, "tcp", out var fellBack);
    if (fellBack)
    {
        bootLogger.LogWarning(
            "Peer transport '{Requested}' not available — using 'tcp' fallback.", requested);
    }
    return transport;
});

// Controller client (and its connection pool) for pushing LeaderAndIsr to
// brokers and — as the leader-side IIsrChangeNotifier — reporting ISR changes
// back to the controller (#69). Registered before ReplicaManager resolves it;
// ControllerClient has no ReplicaManager/ClusterController dependency, so there
// is no DI cycle (IPeerTransport -> ConnectionPool -> ControllerClient ->
// ReplicaManager -> ClusterController).
builder.Services.AddSingleton(sp => new ConnectionPool(
    sp.GetRequiredService<ILogger<ConnectionPool>>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Transport.IPeerTransport>()));
// #60 Inc5: the unkeyed IIsrChangeNotifier is the finalized-level gate — it routes a partition
// leader's ISR report to the native SRWV client once the whole cluster advertises the native
// inter-broker protocol, and falls back to the Kafka plugin's wire client (registered KEYED under
// GatedControllerReplicaRpc.WireFallbackServiceKey) until then. A broker without the Kafka plugin
// has no fallback while the cluster is pinned to the Kafka wire (plugin-free join completes with
// native registration, Inc6).
builder.Services.AddSingleton(sp => new NativeControllerClient(
    sp.GetRequiredService<ConnectionPool>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<ClusteringConfig>(),
    sp.GetRequiredService<ILogger<NativeControllerClient>>()));
builder.Services.AddSingleton<IIsrChangeNotifier>(sp => new GatedControllerReplicaRpc(
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<NativeControllerClient>(),
    sp.GetKeyedService<IIsrChangeNotifier>(GatedControllerReplicaRpc.WireFallbackServiceKey),
    sp.GetRequiredService<ILogger<GatedControllerReplicaRpc>>()));
// #60 Inc7: transaction-marker replication follows the same gate — native SRWV once the cluster is
// finalized to native, else the Kafka plugin's wire replicator (registered KEYED as the fallback).
builder.Services.AddSingleton(sp => new NativeTransactionMarkerReplicator(
    sp.GetRequiredService<ConnectionPool>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<ClusteringConfig>().BrokerId,
    sp.GetRequiredService<ILogger<NativeTransactionMarkerReplicator>>()));
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionMarkerReplicator>(sp => new GatedTransactionMarkerReplicator(
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<NativeTransactionMarkerReplicator>(),
    sp.GetKeyedService<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionMarkerReplicator>(GatedTransactionMarkerReplicator.WireFallbackServiceKey),
    sp.GetRequiredService<ILogger<GatedTransactionMarkerReplicator>>()));
builder.Services.AddSingleton(sp => new ReplicaManager(
    sp.GetRequiredService<ILogger<ReplicaManager>>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<ClusteringConfig>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Transport.IPeerTransport>(),
    sp.GetRequiredService<BrokerMetrics>(),
    sp.GetService<IIsrChangeNotifier>()));
// #164, #227 — who leads a partition, for the produce paths of both protocols: the Kafka plugin resolves it, and the
// native handler is given it below.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>(sp =>
    new ClusterStatePartitionLeadership(sp.GetRequiredService<ClusterState>(), sp.GetRequiredService<ClusteringConfig>().BrokerId));
// #122 — the durability gate behind acks=all, registered through the neutral Core contract so the
// Kafka plugin can resolve it without an edge to Clustering.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>(sp =>
    new ReplicaCommitGate(sp.GetRequiredService<ClusterState>(), sp.GetRequiredService<ReplicaManager>()));
// #171 — registration goes through the metadata log, over either wire, so a broker gets the same
// epoch either way: the committed index of its own registration entry. Registered in DI rather than
// built post-build because the Kafka plugin's membership handler resolves it too.
builder.Services.AddSingleton(sp => new BrokerRegistrationCoordinator(
    sp.GetRequiredService<ClusterMembershipService>(),
    sp.GetRequiredService<ClusterController>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<ClusteringConfig>().BrokerId,
    sp.GetRequiredService<ILogger<BrokerRegistrationCoordinator>>()));

builder.Services.AddSingleton<Kuestenlogik.Surgewave.Core.Storage.IPartitionLeaders>(sp => new ClusterPartitionLeaders(
    sp.GetRequiredService<ClusteringConfig>().BrokerId,
    sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>(),
    new NativeRecordForwarder(
        sp.GetRequiredService<ConnectionPool>(), sp.GetRequiredService<ClusterState>(),
        sp.GetRequiredService<ClusteringConfig>().BrokerId,
        sp.GetRequiredService<ILogger<NativeRecordForwarder>>())));
builder.Services.AddSingleton(sp =>
{
    var controller = new ClusterController(
        sp.GetRequiredService<ILogger<ClusterController>>(),
        sp.GetRequiredService<ClusterState>(),
        sp.GetRequiredService<ReplicaManager>(),
        sp.GetRequiredService<ClusteringConfig>());
    var logManager = sp.GetRequiredService<LogManager>();
    // Every topic and every topic config change goes through the controller into the metadata log, whatever the entry
    // point (#214, #119).
    var topics = new MetadataLogTopics(
        controller, controller, sp.GetRequiredService<ClusterState>(), logManager, sp.GetRequiredService<ClusteringConfig>().BrokerId,
        controller.IsFencedBroker);
    logManager.RouteTopicCreation(topics);
    logManager.RouteTopicConfigChanges(topics);
    // The broker's own records go to the leaders of their partitions (#233).
    logManager.RouteAppends(sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Storage.IPartitionLeaders>());
    return controller;
});
builder.Services.AddSingleton(sp => new ReplicationServer(
    sp.GetRequiredService<ILogger<ReplicationServer>>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<ReplicaManager>(),
    sp.GetRequiredService<ClusteringConfig>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Transport.IPeerTransport>()));
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentPlanner(
    sp.GetRequiredService<ClusterController>().IsFencedBroker));
builder.Services.AddSingleton(sp =>
{
    var c = sp.GetRequiredService<BrokerConfig>();
    return new Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentConfig
    {
        DefaultThrottleRateBytesPerSec = (int)c.ReassignmentThrottleBytesPerSec,
        MaxConcurrentReassignments = c.ReassignmentMaxConcurrent
    };
});
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager(
    sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager>>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<ClusterController>(),
    sp.GetRequiredService<ReplicaManager>(),
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<ClusteringConfig>()));
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentExecutor(
    sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentExecutor>>(),
    sp.GetRequiredService<ClusterState>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentPlanner>(),
    sp.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentConfig>()));
builder.Services.AddSingleton(sp => new RecordBatchSerializer(
    sp.GetRequiredService<ILogger<RecordBatchSerializer>>()));
// #333 — the produce path of those that are handed a payload and not a record batch (MQTT, AMQP, WebSocket, gRPC, REST,
// GraphQL), with what the other produce paths are told: who leads a partition and whether a topic is created on first
// use. A client of theirs knows no leaders, so a record for a partition led elsewhere is handed on (#335).
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Core.Storage.IPayloadProducer>(sp =>
{
    var brokerConfig = sp.GetRequiredService<BrokerConfig>();
    var leadership = sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>();
    return new Kuestenlogik.Surgewave.Core.Storage.PayloadProducer(
        sp.GetRequiredService<LogManager>(),
        new Kuestenlogik.Surgewave.Core.Storage.PayloadProducerOptions
        {
            AutoCreateTopics = brokerConfig.AutoCreateTopics,
            DefaultNumPartitions = brokerConfig.DefaultNumPartitions,
            DefaultReplicationFactor = brokerConfig.DefaultReplicationFactor,
            IsNotLedHere = leadership.IsNotLedHere,
            AppendAtLeader = sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Storage.IPartitionLeaders>().AppendAtLeaderAsync,
        },
        sp.GetRequiredService<RecordBatchSerializer>(),
        sp.GetService<TimeProvider>());
});
builder.Services.AddSingleton(sp => new BandwidthQuotaManager(
    sp.GetRequiredService<BrokerConfig>().BandwidthQuota,
    sp.GetRequiredService<ILogger<BandwidthQuotaManager>>()));

// Group-coordination + offset services in DI (#59 phase 2a). Same singletons as
// before, now DI-managed, so both hosts compose them identically and the Kafka
// handlers can later be DI-resolved. Behaviour-preserving.
// Group offsets live in __consumer_offsets (#205): this broker serves the groups of the partitions it leads, loaded
// when it takes a partition over, and answers a commit once the in-sync replicas have it.
builder.Services.AddSingleton(sp =>
{
    var store = new OffsetStore(
        sp.GetRequiredService<LogManager>(),
        sp.GetRequiredService<RecordBatchSerializer>(),
        sp.GetRequiredService<BrokerConfig>().OffsetsTopicNumPartitions,
        sp.GetRequiredService<ILogger<OffsetStore>>());
    store.FollowLeadershipOf(
        sp.GetRequiredService<ReplicaManager>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>());
    return store;
});
// The share coordinators: share partitions' state in __share_group_state, kept by its partitions' leaders (#228).
builder.Services.AddSingleton(sp =>
{
    var store = new Kuestenlogik.Surgewave.Broker.ShareGroups.ShareStateStore(
        sp.GetRequiredService<LogManager>(),
        sp.GetRequiredService<RecordBatchSerializer>(),
        sp.GetRequiredService<BrokerConfig>().ShareStateTopicNumPartitions,
        sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareStateStore>>());
    store.FollowLeadershipOf(
        sp.GetRequiredService<ReplicaManager>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>());
    return store;
});
// A partition leader asks its own share coordinator, or the broker that coordinates the key.
builder.Services.AddSingleton(sp =>
{
    var persister = new Kuestenlogik.Surgewave.Broker.ShareGroups.RoutingShareStatePersister(
        sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareStateStore>());
    persister.SetRemote(new NativeShareStatePersister(
        sp.GetRequiredService<ConnectionPool>(),
        sp.GetRequiredService<ClusterState>(),
        sp.GetRequiredService<ClusteringConfig>().BrokerId,
        sp.GetRequiredService<ILogger<NativeShareStatePersister>>()));
    return persister;
});
// Share group state lives in __consumer_offsets with the group's offsets (#219).
// A share partition is served by the partition's leader (#228).
builder.Services.AddSingleton(sp =>
{
    var coordinator = new Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator(
        sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>>(),
        sp.GetRequiredService<LogManager>(),
        sp.GetRequiredService<OffsetStore>(),
        Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupDefaults.From(sp.GetRequiredService<BrokerConfig>()),
        shareState: sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.RoutingShareStatePersister>());
    coordinator.SetPartitionLeadership(sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>());
    return coordinator;
});
// Neutral contract (#59) resolves to the same singleton so the Kafka adapter (ShareGroupApiHandler)
// depends only on Coordination, not the broker-internal coordinator type.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.ShareGroups.IShareGroupCoordinator>(
    sp => sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>());
// A group's configs (KIP-1240, KIP-1191) are described and changed over the Kafka wire (#193).
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.ShareGroups.IShareGroupConfigStore>(
    sp => sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>());
// KIP-848 group state lives in __consumer_offsets with the group's offsets (#219).
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Broker.ConsumerGroupV2.ConsumerGroupV2Coordinator(
    sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.ConsumerGroupV2.ConsumerGroupV2Coordinator>>(),
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<OffsetStore>()));
// Neutral contract (#59) resolves to the same singleton so the Kafka adapter depends only on Coordination.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Consumer.IConsumerGroupV2Coordinator>(
    sp => sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.ConsumerGroupV2.ConsumerGroupV2Coordinator>());
builder.Services.AddSingleton(sp => new ConsumerGroupCoordinator(
    sp.GetRequiredService<ILogger<ConsumerGroupCoordinator>>(),
    sp.GetRequiredService<OffsetStore>(),
    sp.GetRequiredService<LogManager>(),
    aclAuthorizer: null,
    observability: sp.GetService<Kuestenlogik.Surgewave.Core.Observability.SurgewaveBrokerObservability>(),
    v2Coordinator: sp.GetRequiredService<Kuestenlogik.Surgewave.Coordination.Consumer.IConsumerGroupV2Coordinator>(),
    streamsCoordinator: sp.GetRequiredService<Kuestenlogik.Surgewave.Coordination.Streams.IStreamsGroupCoordinator>())
{
    InitialRebalanceDelay = TimeSpan.FromMilliseconds(sp.GetRequiredService<BrokerConfig>().GroupInitialRebalanceDelayMs),
});
// Neutral contract (#59) resolves to the same singleton so the Kafka adapter (ConsumerGroupApiHandler)
// depends only on Coordination, not the broker-internal coordinator type.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Consumer.IConsumerGroupCoordinator>(
    sp => sp.GetRequiredService<ConsumerGroupCoordinator>());
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Broker.StreamsGroups.StreamsGroupCoordinator(
    sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.StreamsGroups.StreamsGroupCoordinator>>(),
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<OffsetStore>(),
    Kuestenlogik.Surgewave.Broker.StreamsGroups.StreamsGroupSettings.From(sp.GetRequiredService<BrokerConfig>())));
// Neutral contract (#59) resolves to the same singleton so the Kafka adapter (StreamsGroupApiHandler)
// depends only on Coordination, not the broker-internal coordinator type.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Streams.IStreamsGroupCoordinator>(
    sp => sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.StreamsGroups.StreamsGroupCoordinator>());
// Who coordinates which group: the leader of its __consumer_offsets partition, one answer for the Kafka and
// the native FindCoordinator alike (#204).
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Coordinators.ICoordinatorLocator>(
    sp => new ClusterCoordinatorLocator(sp.GetRequiredService<ClusterState>()));
builder.Services.AddSingleton(sp =>
{
    var coordinator = new NativeGroupCoordinator(
        sp.GetRequiredService<ILogger<NativeGroupCoordinator>>(),
        sp.GetRequiredService<OffsetStore>());
    coordinator.SetCoordinatorLocator(
        sp.GetRequiredService<Kuestenlogik.Surgewave.Coordination.Coordinators.ICoordinatorLocator>());
    return coordinator;
});

// Transaction + quota + delegation stack in DI (#59 phase 2a). Same singletons,
// now DI-managed so the Kafka handlers can be DI-resolved. Behaviour-preserving.
builder.Services.AddSingleton(sp =>
{
    var config = sp.GetRequiredService<BrokerConfig>();
    return new ProducerStateManager(new ProducerIdBlocks(config.BrokerId, config.DataDirectory));
});
builder.Services.AddSingleton(sp => new TransactionIndex());
// #335 — the queue view and the AMQP and WebSocket adapters hand out committed records alone.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Core.Storage.ITransactionOutcomes>(sp => sp.GetRequiredService<TransactionIndex>());
// Transaction state lives in __transaction_state (#197): this broker coordinates the transactional ids of the
// partitions it leads, read when it takes a partition over.
builder.Services.AddSingleton(sp => new Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog(
    sp.GetRequiredService<LogManager>(),
    sp.GetRequiredService<RecordBatchSerializer>(),
    sp.GetRequiredService<BrokerConfig>().TransactionStateLogNumPartitions,
    sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog>>()));
builder.Services.AddSingleton(sp =>
{
    var coordinator = new TransactionCoordinator(
        sp.GetRequiredService<ProducerStateManager>(),
        sp.GetRequiredService<LogManager>(),
        sp.GetRequiredService<TransactionIndex>(),
        sp.GetRequiredService<OffsetStore>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog>(),
        sp.GetRequiredService<ILogger<TransactionCoordinator>>());
    // Followed only once the coordinator is attached, so no partition is read before it can take the transactions.
    sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog>().FollowLeadershipOf(
        sp.GetRequiredService<ReplicaManager>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>());
    // Markers go to the partitions' leaders through the gated (native / Kafka-wire) replicator — the host's unkeyed
    // ITransactionMarkerReplicator — and a partition this broker leads is verified with the id's coordinator (#197).
    coordinator.JoinCluster(
        sp.GetService<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionMarkerReplicator>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>(),
        new NativeTransactionVerifier(
            sp.GetRequiredService<ConnectionPool>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ClusteringConfig>().BrokerId,
            sp.GetRequiredService<ILogger<NativeTransactionVerifier>>()));
    return coordinator;
});
// Neutral contract (#59) resolves to the same singleton so the Kafka adapter (TransactionApiHandler)
// depends only on Coordination, not the broker-internal coordinator type.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionCoordinator>(
    sp => sp.GetRequiredService<TransactionCoordinator>());
builder.Services.AddSingleton(sp => new QuotaManager(
    sp.GetRequiredService<BrokerConfig>().Quotas,
    sp.GetRequiredService<ILogger<QuotaManager>>(),
    sp.GetRequiredService<BrokerConfig>().DataDirectory));
builder.Services.AddSingleton(sp => new DelegationTokenManager(
    sp.GetRequiredService<BrokerConfig>().DelegationTokens,
    sp.GetRequiredService<BrokerConfig>().DataDirectory,
    sp.GetRequiredService<ILogger<DelegationTokenManager>>()));

// Neutral broker features in DI (#59 phase 2a). Conditional ones register only when
// enabled (bootstrap-bound config); the Kafka handlers (2b) DI-resolve them nullable.
// Post-build side-effects (metrics accessors, audit async init) stay in the bootstrap.
var featuresConfig = builder.Configuration.GetSection(BrokerConfig.SectionName).Get<BrokerConfig>() ?? new BrokerConfig();
if (featuresConfig.Audit.Enabled && featuresConfig.Audit.TopicSinkEnabled)
    builder.Services.AddSingleton(sp => new AuditTopicSink(
        sp.GetRequiredService<LogManager>(),
        sp.GetRequiredService<RecordBatchSerializer>(),
        sp.GetRequiredService<BrokerConfig>().Audit,
        sp.GetRequiredService<ILogger<AuditTopicSink>>()));
builder.Services.AddSingleton(sp => new AuditLogger(
    sp.GetRequiredService<BrokerConfig>(),
    sp.GetRequiredService<ILogger<AuditLogger>>(),
    sp.GetService<AuditTopicSink>()));
if (featuresConfig.Deduplication.Enabled)
    builder.Services.AddSingleton(sp => new DeduplicationManager(
        sp.GetRequiredService<BrokerConfig>().Deduplication,
        sp.GetRequiredService<BrokerMetrics>(),
        sp.GetRequiredService<ILogger<DeduplicationManager>>()));
if (featuresConfig.DelayDelivery.Enabled)
    builder.Services.AddSingleton(sp => new DelayIndex(
        sp.GetRequiredService<BrokerConfig>().DelayDelivery,
        sp.GetRequiredService<BrokerMetrics>(),
        sp.GetRequiredService<ILogger<DelayIndex>>()));
if (featuresConfig.Ttl.Enabled)
    builder.Services.AddSingleton(sp => new TtlIndex(
        sp.GetRequiredService<BrokerConfig>().Ttl,
        sp.GetRequiredService<BrokerMetrics>(),
        sp.GetRequiredService<ILogger<TtlIndex>>()));

// #59 b5 ATOMIC FLIP: the Kafka request-handler stack, the SASL/SCRAM/OAUTHBEARER services, and
// the Kafka connection loop moved into the Kafka plugin (SurgewaveKafkaProtocolPlugin.ConfigureServices,
// activated by ActivateProtocols above when Surgewave:Kafka:Enabled). The host keeps only the SHARED
// ACL authorizer (native gRPC + REST consume it) and exposes the protocol-neutral service seams the
// relocated handlers resolve against.
builder.Services.AddAclAuthorizer(featuresConfig);

// Neutral seams (Broker.Abstractions / Coordination) so the relocated Kafka handlers can resolve the
// broker's concrete services without naming them (#59 b5).
builder.Services.AddSingleton<IBrokerConfigView>(sp => sp.GetRequiredService<BrokerConfig>());
builder.Services.AddSingleton<IDynamicBrokerConfig>(sp => sp.GetRequiredService<DynamicBrokerConfig>());
builder.Services.AddSingleton<IBrokerMetrics>(sp => sp.GetRequiredService<BrokerMetrics>());
builder.Services.AddSingleton<IQuotaManager>(sp => sp.GetRequiredService<QuotaManager>());
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Quotas.IBandwidthQuota>(sp => sp.GetRequiredService<BandwidthQuotaManager>());
builder.Services.AddSingleton<IDelegationTokenService>(sp => sp.GetRequiredService<DelegationTokenManager>());
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Audit.IAuditLogger>(sp => sp.GetRequiredService<AuditLogger>());
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Transactions.IProduceTransactionCoordinator>(sp => sp.GetRequiredService<TransactionCoordinator>());
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionMarkerSink>(sp => sp.GetRequiredService<TransactionCoordinator>());
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.AutoTuning.IColdStartProfiler>(sp => sp.GetService<Kuestenlogik.Surgewave.Broker.AutoTuning.ColdStartWorkloadProfiler>()!);
builder.Services.AddSingleton(sp => sp.GetRequiredService<BrokerConfig>().Telemetry);
if (featuresConfig.Deduplication.Enabled)
    builder.Services.AddSingleton<IDeduplicationManager>(sp => sp.GetRequiredService<DeduplicationManager>());
if (featuresConfig.DelayDelivery.Enabled)
    builder.Services.AddSingleton<IDelayIndex>(sp => sp.GetRequiredService<DelayIndex>());
if (featuresConfig.Ttl.Enabled)
    builder.Services.AddSingleton<ITtlIndex>(sp => sp.GetRequiredService<TtlIndex>());

// KIP-714 telemetry ingestor: preserve the optional topic-sink decorator (Surgewave:Telemetry:
// TopicSinkEnabled) host-side; the plugin's TelemetryApiHandler resolves the resulting ITelemetryIngestor.
builder.Services.AddSingleton<Kuestenlogik.Surgewave.Broker.Telemetry.ITelemetryIngestor>(sp =>
{
    var telemetryConfig = sp.GetRequiredService<BrokerConfig>().Telemetry;
    Kuestenlogik.Surgewave.Broker.Telemetry.ITelemetryIngestor ingestor =
        sp.GetRequiredService<Kuestenlogik.Surgewave.Broker.Telemetry.LoggingTelemetryIngestor>();
    if (telemetryConfig.Enabled && telemetryConfig.TopicSinkEnabled)
    {
        var telemetrySink = new Kuestenlogik.Surgewave.Broker.Telemetry.TelemetryTopicSink(
            sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<RecordBatchSerializer>(),
            telemetryConfig,
            sp.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.Telemetry.TelemetryTopicSink>>());
        ingestor = new Kuestenlogik.Surgewave.Broker.Telemetry.TopicForwardingTelemetryIngestor(ingestor, telemetrySink);
    }
    return ingestor;
});

// Raft components in DI so the plugin's RaftApiHandler can resolve them (#59 b5). The
// post-build init below resolves these SAME singletons to wire SetRaftNode. Unconditional
// since #163 step 3: the metadata log is the only model, so there is no configuration in
// which a broker does without one.
{
    builder.Services.AddSingleton(sp => new RaftPersistence(
        sp.GetRequiredService<ILogger<RaftPersistence>>(),
        sp.GetRequiredService<ClusteringConfig>()));
    builder.Services.AddSingleton(sp => new RaftTransport(
        sp.GetRequiredService<ILogger<RaftTransport>>(),
        sp.GetRequiredService<ClusterState>(),
        sp.GetRequiredService<ClusteringConfig>(),
        sp.GetRequiredService<Kuestenlogik.Surgewave.Transport.IPeerTransport>()));
    // A committed assignment or leader change becomes a local leader or follower through this queue (#165, #176).
    // The host built the state machine without it, so a broker never acted on the log: after a restart the
    // replayed topics stood in the cluster state with no partition behind them (#212).
    builder.Services.AddSingleton(sp => new ReplicationTransitionQueue(
        sp.GetRequiredService<ReplicaManager>(),
        sp.GetRequiredService<ClusteringConfig>().BrokerId,
        sp.GetRequiredService<ILogger<ReplicationTransitionQueue>>()));
    builder.Services.AddSingleton(sp => new MetadataStateMachine(
        sp.GetRequiredService<ILogger<MetadataStateMachine>>(),
        sp.GetRequiredService<ClusterState>(),
        sp.GetRequiredService<ClusterMembershipService>(),
        sp.GetRequiredService<ReplicationTransitionQueue>()));
    builder.Services.AddSingleton(sp => new RaftNode(
        sp.GetRequiredService<ILogger<RaftNode>>(),
        sp.GetRequiredService<ClusteringConfig>(),
        sp.GetRequiredService<RaftPersistence>(),
        sp.GetRequiredService<RaftTransport>(),
        sp.GetRequiredService<MetadataStateMachine>()));
}

var app = builder.Build();

// Get dependencies
var logger = app.Services.GetRequiredService<ILogger<Program>>();
var config = app.Services.GetRequiredService<BrokerConfig>();

// A data directory this process may not write to ends the start by saying so and how to mend it (#276), before
// the first component that writes to it ends it with an access-denied stack trace.
if (DataDirectoryAccess.Problem(config.DataDirectory) is { } dataDirectoryProblem)
{
    logger.LogCritical("{Problem}", dataDirectoryProblem);
    await app.DisposeAsync();
    return 1;
}

var logManager = app.Services.GetRequiredService<LogManager>();

// REST auth gate must sit ahead of the endpoint mappings below (#37).
app.UseSurgewaveRestApiAuth(config.Security.RestApiAuth, config.Security.OAuth2, logger);

// Second, narrower gate for the case the one above stands down: with auth
// disabled (the default), writes to the privilege-granting management
// endpoints — plugin trust store, package repositories, cluster links — are
// accepted from loopback only. See GHSA-2fv9-qr54-gjhp.
app.UseSurgewavePrivilegedWriteGuard(config.Security.RestApiAuth, logger);

// No API request is answered from metadata the broker has not applied yet (#250); health and metrics are.
app.UseSurgewaveMetadataCatchUpGate(app.Services.GetRequiredService<ClusterController>());

// Apply SIMD configuration from appsettings
SimdBigEndian.MinBatchSize = config.SimdBatchThreshold;

logger.LogInformation("Surgewave Broker v{Version} — event streaming platform for .NET",
    Kuestenlogik.Surgewave.Clustering.Upgrades.BrokerVersion.Current);



logger.LogInformation("SIMD BigEndian: {Implementation} (threshold: {Threshold})",
    SimdBigEndian.Implementation, config.SimdBatchThreshold);
logger.LogInformation("Storage engine: {StorageEngine} ({Persistent})",
    config.StorageEngine, string.Equals(config.StorageEngine, StorageEngines.File, StringComparison.OrdinalIgnoreCase) ? "persistent" : "ephemeral");


// Register and initialize tiered storage
TieredStorageInitializer.RegisterProviders();
#pragma warning disable CA2000 // Stopped by the HostCleanup at the end of this file
var tieredStorageManager = TieredStorageInitializer.Create(config, logger);
#pragma warning restore CA2000

// Resolve the DI-registered singletons (all registered as factory singletons before
// app.Build so IBrokerPlugin.Configure can also resolve them via IServiceProvider).
var metrics = app.Services.GetRequiredService<BrokerMetrics>();
var clusterState = app.Services.GetRequiredService<ClusterState>();
var clusteringConfig = app.Services.GetRequiredService<ClusteringConfig>();

// #170 — the configuration is checked before anything starts, and an invalid one stops the broker.
// Every one of these rules was written as a startup gate and none of them was one: Validate() was
// reachable only through /api/config/validate, so a setting whose wrong value looks like a cluster
// problem rather than a config problem stayed silent until somebody thought to call the endpoint.
// Both configs together, so an operator fixing a deployment file sees every mistake in it at once.
ConfigValidator.ThrowIfAnyInvalid(config, clusteringConfig);
if (kafkaProperties is not null)
{
    logger.LogInformation("Kafka properties: {Count} settings taken over", kafkaProperties.Settings.Count);
    if (kafkaProperties.Unknown.Count > 0)
        logger.LogWarning("Kafka properties without a counterpart, ignored: {Properties}", string.Join(", ", kafkaProperties.Unknown));
}

// #203 — the cluster id every client is told, checked before anything starts: a configured id that is not the one
// this broker persisted stops it. The first controller writes the cluster's id to the metadata log and every broker
// adopts it from there.
var clusterIdentity = app.Services.GetRequiredService<ClusterIdManager>();
config.UseClusterIdentity(() => clusterIdentity.ClusterId);

var replicaManager = app.Services.GetRequiredService<ReplicaManager>();
var clusterController = app.Services.GetRequiredService<ClusterController>();
clusterController.SetClusterIdentity(clusterIdentity);
var replicationServer = app.Services.GetRequiredService<ReplicationServer>();

// #121 — the failure detector. Without it ClusterController._heartbeatManager is null, and since
// HandleBrokerFailedAsync is reachable ONLY from HeartbeatManager.OnBrokerFailed, the shipped broker
// never shrank an ISR on failure, never elected a leader away from a dead broker, and never replaced
// a dead controller — the embedded runtime has wired this since day one, the real process never did.
// It has to be this detector rather than the native lifecycle heartbeat: that one runs follower ->
// controller only (NativeBrokerLifecycleClient.ResolveController returns null on the controller), so
// it structurally cannot observe the controller's own death, which is the case that strands a
// cluster. Disposed via ApplicationStopping below, so CA2000 does not apply.
#pragma warning disable CA2000
var heartbeatManager = new HeartbeatManager(
    app.Services.GetRequiredService<ILogger<HeartbeatManager>>(), clusterState, clusteringConfig);
#pragma warning restore CA2000
clusterController.SetHeartbeatManager(heartbeatManager);
replicationServer.SetHeartbeatManager(heartbeatManager);

// #72 Inc4 — controller-epoch high-water: prime the epoch from the node-local persisted floor so a
// RESTARTED broker elects strictly above every reign it already observed, and persist every strict
// advance. Broker epochs no longer ride on this — they are committed metadata-log indices (#171) —
// so what remains is keeping the controller epoch itself monotone across restarts.
var controllerEpochStore = new ControllerEpochStore(
    clusteringConfig.DataDirectory, app.Services.GetRequiredService<ILogger<ControllerEpochStore>>());
clusterState.PrimeControllerEpochFloor(controllerEpochStore.Load());
clusterState.OnControllerEpochAdvanced = controllerEpochStore.Save;

// #60 Inc5/Inc6b — wire the native SRWV inter-broker receive server onto the ReplicationServer's
// shared port (the embedded runtime has done this since Inc4; the production host must too, or native
// control-plane frames from peers would be answered with garbage by the legacy decode path). It also
// routes native registration/heartbeat through the shared membership authority (Inc6b).
// Unconditional: native clustering must not depend on the Kafka plugin. Legacy fetch/Raft frames
// sit below the native opcode band, so the hot path is untouched.
var membershipService = app.Services.GetRequiredService<ClusterMembershipService>();
var registrationCoordinator = app.Services.GetRequiredService<BrokerRegistrationCoordinator>();

// When THIS broker is both controller and partition leader, its own ISR report has to reach the
// metadata log rather than the wire — and this host wired nothing at all (#176).
var nativeControllerClient = app.Services.GetRequiredService<NativeControllerClient>();
nativeControllerClient.SetIsrUpdateApplier(clusterController);
// #180 — how this broker asks the controller to move its partitions when it leaves.
clusterController.SetControlledShutdownRequester(nativeControllerClient);
clusterController.SetTopicCreationRequester(nativeControllerClient);
// #228 — a group's configs are in the metadata log, changed through the controller and read by every broker.
clusterController.SetGroupConfigRequester(nativeControllerClient);
clusterController.SetQuorumRequester(nativeControllerClient);
clusterController.SetTopicConfigRequester(nativeControllerClient);
clusterController.SetLeaderElectionRequester(nativeControllerClient);
// #162 — a broker's heartbeat reports a failed log directory; the controller moves the partitions off it.
clusterController.SetMembership(membershipService);
app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>()
    .SetGroupConfigStore(new ClusterGroupConfigStore(clusterState, clusterController));

// A share group's dead letters go to the leaders of its dead letter topic's partitions (#193).
var deadLetterLeadership = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>();
var deadLetters = new Kuestenlogik.Surgewave.Broker.ShareGroups.LocalDeadLetterAppender(
    app.Services.GetRequiredService<LogManager>(), deadLetterLeadership,
    app.Services.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>());
app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>()
    .SetDeadLetterAppenders(deadLetterLeadership, deadLetters, new NativeDeadLetterAppender(
        app.Services.GetRequiredService<ConnectionPool>(), clusterState, clusteringConfig.BrokerId,
        app.Services.GetRequiredService<ILogger<NativeDeadLetterAppender>>()));

replicationServer.SetNativeInterBrokerServer(new NativeInterBrokerServer(
    app.Services.GetRequiredService<ILogger<NativeInterBrokerServer>>(),
    new ClusterStateInterBrokerService(
        app.Services.GetRequiredService<ILogger<ClusterStateInterBrokerService>>(),
        clusterState, replicaManager, app.Services.GetRequiredService<LogManager>(),
        clusteringConfig.BrokerId, isrUpdateApplier: clusterController, membership: membershipService,
        markerSink: app.Services.GetService<Kuestenlogik.Surgewave.Coordination.Transactions.ITransactionMarkerSink>(),
        registrationCoordinator: registrationCoordinator,
        shutdownCoordinator: clusterController,
        topicCreator: clusterController,
        groupConfigs: clusterController,
        topicConfigs: clusterController,
        quorum: clusterController,
        leaderElector: clusterController,
        transactionVerifier: app.Services.GetRequiredService<TransactionCoordinator>(),
        commitGate: app.Services.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>(),
        shareState: app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareStateStore>(),
        deadLetters: deadLetters)));

// #60 Inc6b — the native broker-lifecycle loop: a plugin-free broker registers with the controller
// over the ReplicationPort and heartbeats, so it JOINS the cluster. No-ops on the controller/seed
// and when standalone.
// Disposed via the ApplicationStopping registration below (not in this scope), so CA2000 doesn't apply.
#pragma warning disable CA2000
var lifecycleLoop = new BrokerLifecycleLoop(
    new NativeBrokerLifecycleClient(
        app.Services.GetRequiredService<ConnectionPool>(), clusterState, clusteringConfig,
        app.Services.GetRequiredService<ILogger<NativeBrokerLifecycleClient>>()),
    clusteringConfig,
    app.Services.GetRequiredService<ILogger<BrokerLifecycleLoop>>(),
    // What this broker has consumed of the metadata log; the controller unfences it by that (#316).
    metadataPosition: () => app.Services.GetRequiredService<RaftNode>().LastAppliedIndex,
    offlineLogDirs: () => app.Services.GetRequiredService<LogManager>().OfflineLogDirectoryIds,
    clusterIdentity: clusterIdentity,
    directoryId: () => app.Services.GetRequiredService<LogManager>().LogDirectory.Id,
    membership: membershipService);
#pragma warning restore CA2000
// The registration this loop makes is this process's own: the startup handshake waits for it (#271).
clusterController.SetLifecycleIncarnation(lifecycleLoop.IncarnationId, lifecycleLoop.RequestHeartbeat);
clusterController.SetLocalDirectoryId(app.Services.GetRequiredService<LogManager>().LogDirectory.Id);
// The controller hears of a failed log directory with the next heartbeat, sent at once rather than after the interval
// (#162).
app.Services.GetRequiredService<LogManager>().LogDirectory.WentOffline += _ => lifecycleLoop.RequestHeartbeat();

// Initialize Raft consensus — every broker has a metadata log (#163 step 3).
RaftNode raftNode;
RaftTransport raftTransport;
RaftPersistence raftPersistence;
{
    logger.LogInformation("Initializing Raft consensus mode...");

    // Resolve the DI-registered Raft singletons (registered pre-build so the Kafka plugin's
    // RaftApiHandler resolves the SAME RaftNode/RaftPersistence, #59 b5).
    raftPersistence = app.Services.GetRequiredService<RaftPersistence>();
    raftTransport = app.Services.GetRequiredService<RaftTransport>();
    raftNode = app.Services.GetRequiredService<RaftNode>();

    // Wire up Raft to replication components
    replicationServer.SetRaftNode(raftNode);
    clusterController.SetRaftNode(raftNode);
    // Caught up includes acting on the log: leading and following the partitions it gives this broker (#250).
    clusterController.SetReplicationTransitions(app.Services.GetRequiredService<ReplicationTransitionQueue>());

    logger.LogInformation("Raft consensus initialized (BrokerId={BrokerId}, DataDir={DataDir})",
        config.BrokerId, config.ResolvedRaftDataDirectory);
}

// Initialize rolling upgrade infrastructure
var rollingUpgradeConfig = new RollingUpgradeConfig
{
    GracefulShutdownTimeout = TimeSpan.FromSeconds(config.ShutdownTimeoutSeconds),
};
var versionCompatibilityChecker = new VersionCompatibilityChecker();
var leadershipTransferLogger = app.Services.GetRequiredService<ILogger<LeadershipTransfer>>();
var leadershipTransfer = new LeadershipTransfer(
    leadershipTransferLogger, clusterState, clusterController, clusteringConfig, rollingUpgradeConfig);
var shutdownOrchestratorLogger = app.Services.GetRequiredService<ILogger<GracefulShutdownOrchestrator>>();
var shutdownOrchestrator = new GracefulShutdownOrchestrator(
    shutdownOrchestratorLogger, clusteringConfig, rollingUpgradeConfig,
    clusterState, leadershipTransfer, raftNode);

logger.LogInformation("Rolling upgrade infrastructure initialized (version={Version})", BrokerVersion.Current);

// Start Surgewave broker (Kafka wire protocol over TCP)
var brokerLogger = app.Services.GetRequiredService<ILogger<SurgewaveBroker>>();
var recordBatchSerializer = app.Services.GetRequiredService<RecordBatchSerializer>();
var offsetStore = app.Services.GetRequiredService<OffsetStore>();

// Register gRPC service implementations with required dependencies
var payloadProducer = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Core.Storage.IPayloadProducer>();
ProducerServiceImplHolder.Instance = new ProducerServiceImpl(payloadProducer);
// Offsets through the group's coordinator, as the Kafka path's OffsetCommit and OffsetFetch (#221).
var grpcGroupOffsets = new Kuestenlogik.Surgewave.Api.Grpc.Server.GroupOffsets(
    app.Services.GetRequiredService<Kuestenlogik.Surgewave.Coordination.Consumer.IConsumerGroupCoordinator>(),
    app.Services.GetRequiredService<Kuestenlogik.Surgewave.Coordination.Coordinators.ICoordinatorLocator>());
ConsumerServiceImplHolder.Instance = new ConsumerServiceImpl(
    logManager,
    recordBatchSerializer.ParseRecordBatch,
    grpcGroupOffsets.CommitAsync,
    grpcGroupOffsets.Fetch,
    grpcGroupOffsets.CoordinatorOf);
AdminServiceImplHolder.Instance = new AdminServiceImpl(
    config.BrokerId,
    config.Host,
    config.Port,
    config.GrpcPort,
    getPartitionInfo: (topic, partition) =>
    {
        var tp = new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = partition };
        var log = logManager.GetLog(tp);
        if (log == null) return null;
        return new PartitionInfoDto(
            partition,
            config.BrokerId,
            [config.BrokerId],
            [config.BrokerId],
            log.HighWatermark,
            log.LogStartOffset);
    },
    describeBrokerConfig: () =>
    {
        // Effective broker config from DynamicBrokerConfig (static values +
        // persisted dynamic overrides) instead of the former in-memory fake. By Kafka's names, and on a broker without
        // the Kafka protocol by the settings' own (#70).
        var dyn = app.Services.GetRequiredService<DynamicBrokerConfig>();
        IReadOnlySet<string> dynamicKeys = kafkaProtocolActive ? DynamicBrokerConfig.DynamicConfigKeys : DynamicBrokerConfig.DynamicSettings;
        IReadOnlySet<string> readOnly = kafkaProtocolActive ? DynamicBrokerConfig.ReadOnlyConfigKeys : DynamicBrokerConfig.ReadOnlySettings;
        var entries = new List<BrokerConfigEntryDto>();
        foreach (var key in dynamicKeys
                     .Concat(readOnly)
                     .Distinct(StringComparer.OrdinalIgnoreCase)
                     .OrderBy(k => k, StringComparer.OrdinalIgnoreCase))
        {
            var value = dyn.GetConfig(key) ?? "";
            var isSensitive = key.Contains("password", StringComparison.OrdinalIgnoreCase)
                || key.Contains("secret", StringComparison.OrdinalIgnoreCase)
                || key.Contains("token", StringComparison.OrdinalIgnoreCase);
            entries.Add(new BrokerConfigEntryDto(
                key,
                isSensitive && value.Length > 0 ? "********" : value,
                IsDefault: !dyn.IsDynamicallySet(key),
                IsReadOnly: readOnly.Contains(key),
                IsSensitive: isSensitive));
        }
        return entries;
    },
    setBrokerConfig: (key, value) =>
        app.Services.GetRequiredService<DynamicBrokerConfig>().SetConfig(key, value),
    // Through the controller from a broker that is not it (#297).
    electLeader: async (topic, partition) =>
        await clusterController.ElectLeaderOnRequestAsync(
            new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = partition },
            unclean: false,
            CancellationToken.None) is ClusterRpcStatus.None or ClusterRpcStatus.ElectionNotNeeded);

var queueViewManager = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Core.Queue.IQueueViewManager>();
var shareGroupCoordinator = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.ShareGroups.ShareGroupCoordinator>();

var consumerGroupV2Coordinator = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.ConsumerGroupV2.ConsumerGroupV2Coordinator>();

// Classic coordinator resolves the v2 coordinator (DI-wired) so OffsetCommit/Fetch
// from a KIP-848 consumer falls through to v2 epoch validation when the group is
// not in the classic state map.
var consumerGroupCoordinator = app.Services.GetRequiredService<ConsumerGroupCoordinator>();

var streamsGroupCoordinator = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.StreamsGroups.StreamsGroupCoordinator>();

// Background sweep so groups whose last member silently dies eventually GC.
// The sweep service self-disposes inside the Task.Run so its lifetime is bounded
// by ApplicationStopping; ownership of the constructed instance is transferred
// to that task and the host's stopping callback drives shutdown.
Kuestenlogik.Surgewave.Broker.Lifecycle.GroupCoordinatorSweepRunner.Start(
    app,
    consumerGroupV2Coordinator,
    shareGroupCoordinator,
    streamsGroupCoordinator);

var nativeGroupCoordinator = app.Services.GetRequiredService<NativeGroupCoordinator>();

// Register ConsumerGroupServiceImpl with delegates wired to NativeGroupCoordinator
ConsumerGroupServiceImplHolder.Instance = new ConsumerGroupServiceImpl(
    joinGroup: async (groupId, memberId, groupInstanceId, clientId, protocolType, sessionTimeoutMs, rebalanceTimeoutMs, protocols, cancellationToken) =>
    {
        var protoList = protocols.Select(p => new GroupProtocol(p.Name, p.Metadata)).ToList();
        var result = await nativeGroupCoordinator.JoinGroupAsync(groupId, memberId, groupInstanceId, clientId, protocolType, sessionTimeoutMs, rebalanceTimeoutMs, protoList, cancellationToken);
        return new JoinGroupResultDto(
            result.ErrorCode,
            result.GenerationId,
            result.ProtocolName,
            result.LeaderId,
            result.MemberId,
            result.Members.Select(m => new JoinGroupMemberDto(m.MemberId, m.GroupInstanceId, m.Metadata)).ToList());
    },
    syncGroup: async (groupId, memberId, generationId, assignments, cancellationToken) =>
    {
        var assignList = assignments.Select(a => new MemberAssignment(a.MemberId, a.Assignment)).ToList();
        var result = await nativeGroupCoordinator.SyncGroupAsync(groupId, memberId, generationId, assignList, cancellationToken);
        return new SyncGroupResultDto(result.ErrorCode, result.Assignment);
    },
    heartbeat: (groupId, memberId, generationId) =>
    {
        var result = nativeGroupCoordinator.Heartbeat(groupId, memberId, generationId);
        return new HeartbeatResultDto(result.ErrorCode);
    },
    leaveGroup: (groupId, memberId) =>
    {
        var result = nativeGroupCoordinator.LeaveGroup(groupId, memberId);
        return new LeaveGroupResultDto(result.ErrorCode);
    },
    listGroups: () => nativeGroupCoordinator.ListGroups()
        .Select(g => new GroupInfoDto(g.GroupId, g.ProtocolType, g.State)).ToList(),
    describeGroup: (groupId) =>
    {
        var result = nativeGroupCoordinator.DescribeGroup(groupId);
        return new DescribeGroupResultDto(
            result.ErrorCode,
            result.GroupId,
            result.State,
            result.ProtocolType,
            result.ProtocolName,
            result.GenerationId,
            result.Members.Select(m => new GroupMemberInfoDto(m.MemberId, m.GroupInstanceId, m.ClientId, m.Metadata, m.Assignment)).ToList());
    },
    deleteGroup: (groupId) =>
    {
        var result = nativeGroupCoordinator.DeleteGroup(groupId);
        return new DeleteGroupResultDto(result.ErrorCode);
    },
    findCoordinator: (key, keyType) =>
    {
        var result = nativeGroupCoordinator.FindCoordinator(key, (byte)keyType);
        return new FindCoordinatorResultDto(result.ErrorCode, result.CoordinatorId, result.Host, result.Port);
    });

// What this broker knows of its cluster, for the answers that describe it (#272).
var clusterView = new Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView(
    clusterState, config.BrokerId, heartbeatManager.IsBrokerAlive, () => raftNode.CurrentTerm,
    new Kuestenlogik.Surgewave.Clustering.InterBroker.NativeLeaderOffsets(
        app.Services.GetRequiredService<ConnectionPool>(), clusterState, config.BrokerId,
        app.Services.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Clustering.InterBroker.NativeLeaderOffsets>>()),
    clusterController.IsFencedBroker);

TopicServiceImplHolder.Instance = new TopicServiceImpl(logManager, clusterView);

// Register ClusterServiceImpl with delegates
// The rights to the quorum of the metadata log and the record of its changes (#347): the authorizer and the audit
// log Kafka's requests are held against, where the broker has them.
var quorumAccess = new Kuestenlogik.Surgewave.Broker.Security.QuorumAccess(
    app.Services.GetService<Kuestenlogik.Surgewave.Broker.Security.IAuthorizer>(),
    app.Services.GetService<Kuestenlogik.Surgewave.Broker.Audit.IAuditLogger>());
ClusterServiceImplHolder.Instance = new ClusterServiceImpl(
    getClusterInfo: () =>
    {
        // The cluster's topics, controller and id (#272): the broker asked counted the topics it holds a replica of
        // and named itself the controller.
        var topics = clusterView.Topics;
        return new ClusterInfoDto(
            config.BrokerId, config.Host, config.Port, topics.Count, topics.Sum(t => t.PartitionCount),
            ControllerId: clusterView.ControllerId, ClusterId: clusterState.ClusterId);
    },
    listBrokers: () =>
    {
        // Real broker list from the ClusterState instead of a hard-coded
        // single-broker entry; in single-node operation the
        // ClusterController registers this broker itself.
        // IsAlive was hardcoded true because nothing in this process knew any better. With the
        // failure detector wired (#121) it can answer honestly — and must, since a dead broker now
        // stays in Brokers while its health record says otherwise.
        var brokers = clusterView.Brokers
            .Select(b => new BrokerInfoDto(
                b.Broker.BrokerId, b.Broker.Host, b.Broker.Port,
                b.IsController,
                b.IsAlive,
                b.Broker.Rack,
                PeerTransport: clusteringConfig.InterBrokerTransport,
                b.IsFenced))
            .ToList();

        return brokers.Count > 0
            ? brokers
            : [new BrokerInfoDto(config.BrokerId, config.Host, config.Port, true, true, null,
                PeerTransport: clusteringConfig.InterBrokerTransport)];
    },
    getMetadata: (topicNames) =>
    {
        // The cluster's topics, and who leads and replicates each partition as the cluster knows it (#272): the
        // broker asked named itself the leader and the only replica of every partition of the topics it holds.
        var allTopics = clusterView.Topics.OrderBy(t => t.Name, StringComparer.Ordinal).ToList();
        var filteredTopics = topicNames != null && topicNames.Count > 0
            ? allTopics.Where(t => topicNames.Contains(t.Name)).ToList()
            : allTopics;

        return filteredTopics.Select(t => new TopicMetadataDto(
            t.Name,
            t.PartitionCount,
            Enumerable.Range(0, t.PartitionCount)
                .Select(p => clusterView.Partition(new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = t.Name, Partition = p }) is { } partition
                    ? new PartitionMetadataDto(p, partition.Leader, [.. partition.Replicas], [.. partition.Isr])
                    : new PartitionMetadataDto(p, config.BrokerId, [config.BrokerId], [config.BrokerId]))
                .ToList(),
            t.ReplicationFactor
        )).ToList();
    },
    alterReassignments: (reassignments) =>
    {
        // Real execution through the PartitionReassignmentManager (the same
        // path as the Kafka wire ClusterAdminHandler) instead of a fake success.
        var manager = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager>();
        var results = new List<ReassignmentResultDto>();
        foreach (var r in reassignments)
        {
            var tp = new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = r.Topic, Partition = r.Partition };
            var status = manager.ReassignAsync(tp, r.Replicas, CancellationToken.None).GetAwaiter().GetResult();
            var done = status == Kuestenlogik.Surgewave.Clustering.Replication.ClusterRpcStatus.None;
            results.Add(new ReassignmentResultDto(r.Topic, r.Partition, done,
                done ? null : manager.GetReassignment(tp)?.ErrorMessage ?? $"The reassignment was refused: {status}"));
        }

        return results;
    },
    listReassignments: () =>
    {
        var manager = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager>();
        return [.. manager.GetActiveReassignments().Select(s => new OngoingReassignmentDto(
            s.Topic, s.Partition, s.TargetReplicas, s.AddingReplicas, s.RemovingReplicas))];
    },
    triggerCompaction: async (partitions) =>
    {
        var result = await logManager.ApplyCompactionAsync(CancellationToken.None);
        return new CompactionResultDto(true, (int)result.RecordsRemoved, result.BytesRemoved, result.SegmentsCompacted);
    },
    getCompactionStatus: (partitions) =>
    {
        var topics = logManager.ListTopics()
            .Where(t => t.CleanupPolicy.HasFlag(CleanupPolicy.Compact))
            .ToList();

        var result = new List<CompactionStatusDto>();
        foreach (var topic in topics)
        {
            for (int p = 0; p < topic.PartitionCount; p++)
            {
                var tp = new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic.Name, Partition = p };
                var stats = logManager.GetCompactionStats(tp);
                var dirtyRatio = logManager.GetDirtyRatio(tp) ?? 0.0;
                result.Add(new CompactionStatusDto(
                    topic.Name, p,
                    CompactionEnabled: true,
                    LastCompactionTime: stats?.LastCompaction.ToUnixTimeMilliseconds() ?? 0,
                    CompactionRatio: dirtyRatio));
            }
        }
        return result;
    },
    // The quorum of the metadata log and the changes of its voters (#343): the leader's, whichever broker is asked.
    // Asked for the right and recorded as Kafka's requests are (#347).
    describeQuorum: (caller, ct) =>
        Kuestenlogik.Surgewave.Broker.Hosting.QuorumApi.DescribeAsync(clusterController, clusterState, quorumAccess, caller, ct),
    changeVoter: (change, caller, ct) =>
        Kuestenlogik.Surgewave.Broker.Hosting.QuorumApi.ChangeAsync(clusterController, clusterState, quorumAccess, change, caller, ct));

var producerStateManager = app.Services.GetRequiredService<ProducerStateManager>();
var transactionIndex = app.Services.GetRequiredService<TransactionIndex>();
var transactionCoordinator = app.Services.GetRequiredService<TransactionCoordinator>();

// #59 b5: the native gRPC transaction service returns Kafka-numbered txn error codes; map the
// neutral TxnErrorStatus here rather than reaching into the Kafka plugin's TransactionApiHandler.
// Values are the standard Kafka error codes (INVALID_PRODUCER_EPOCH=47, INVALID_TXN_STATE=48,
// UNKNOWN_PRODUCER_ID=59, UNKNOWN_TOPIC_ID=100) — identical to the former ToErrorCode mapping.
static int TxnStatusToWireCode(Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus status) => status switch
{
    Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus.InvalidProducerEpoch => 47,
    Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus.InvalidTxnState => 48,
    Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus.UnknownProducerId => 59,
    Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus.UnknownTopicId => 100,
    _ => 0,
};

// Register TransactionServiceImpl with delegates wired to TransactionCoordinator
TransactionServiceImplHolder.Instance = new TransactionServiceImpl(
    initProducerId: async (transactionalId, transactionTimeoutMs, producerId, producerEpoch, ct) =>
    {
        var command = new Kuestenlogik.Surgewave.Coordination.Transactions.InitProducerIdCommand
        {
            TransactionalId = transactionalId,
            TransactionTimeoutMs = transactionTimeoutMs,
            ProducerId = producerId,
            ProducerEpoch = (short)producerEpoch
        };
        var response = await transactionCoordinator.InitProducerIdAsync(command, ct);
        return new InitProducerIdResultDto(TxnStatusToWireCode(response.Status), response.ProducerId, response.ProducerEpoch);
    },
    addPartitionsToTxn: async (transactionalId, producerId, producerEpoch, partitions, ct) =>
    {
        var commandTopics = partitions.GroupBy(p => p.Topic)
            .Select(g => new Kuestenlogik.Surgewave.Coordination.Transactions.AddPartitionsTopic(g.Key, g.Select(p => p.Partition).ToList()))
            .ToList();
        var command = new Kuestenlogik.Surgewave.Coordination.Transactions.AddPartitionsToTxnCommand
        {
            TransactionalId = transactionalId,
            ProducerId = producerId,
            ProducerEpoch = (short)producerEpoch,
            Topics = commandTopics
        };
        var response = await transactionCoordinator.AddPartitionsToTxnAsync(command, ct);
        var results = response.Topics.SelectMany(t =>
            t.Partitions.Select(p => (t.Topic, p.Partition, TxnStatusToWireCode(p.Status)))).ToList();
        return new AddPartitionsToTxnResultDto(results);
    },
    addOffsetsToTxn: async (transactionalId, producerId, producerEpoch, groupId, ct) =>
    {
        var command = new Kuestenlogik.Surgewave.Coordination.Transactions.AddOffsetsToTxnCommand
        {
            TransactionalId = transactionalId,
            ProducerId = producerId,
            ProducerEpoch = (short)producerEpoch,
            GroupId = groupId
        };
        var response = await transactionCoordinator.AddOffsetsToTxnAsync(command, ct);
        return new AddOffsetsToTxnResultDto(TxnStatusToWireCode(response.Status));
    },
    txnOffsetCommit: async (transactionalId, groupId, producerId, producerEpoch, generationId, memberId, offsets, ct) =>
    {
        // gRPC path is name-keyed; v6 (TopicId) is a wire-only concern.
        var topicEntries = offsets.GroupBy(o => o.Topic)
            .Select(g => new Kuestenlogik.Surgewave.Coordination.Transactions.TxnOffsetCommitTopic
            {
                Name = g.Key,
                TopicId = Guid.Empty,
                Partitions = g.Select(o => new Kuestenlogik.Surgewave.Coordination.Transactions.TxnOffsetCommitPartition(o.Partition, o.Offset, o.Metadata)).ToList()
            })
            .ToList();
        var command = new Kuestenlogik.Surgewave.Coordination.Transactions.TxnOffsetCommitCommand
        {
            TransactionalId = transactionalId,
            GroupId = groupId,
            ProducerId = producerId,
            ProducerEpoch = (short)producerEpoch,
            Topics = topicEntries
        };
        var response = await transactionCoordinator.TxnOffsetCommitAsync(command, ct);
        var results = response.Topics.SelectMany(t =>
            t.Partitions.Select(p => (t.Name ?? string.Empty, p.Partition, TxnStatusToWireCode(p.Status)))).ToList();
        return new TxnOffsetCommitResultDto(results);
    },
    endTxn: async (transactionalId, producerId, producerEpoch, commit, ct) =>
    {
        var command = new Kuestenlogik.Surgewave.Coordination.Transactions.EndTxnCommand
        {
            TransactionalId = transactionalId,
            ProducerId = producerId,
            ProducerEpoch = (short)producerEpoch,
            Committed = commit
        };
        var response = await transactionCoordinator.EndTxnAsync(command, ct);
        return new EndTxnResultDto(TxnStatusToWireCode(response.Status));
    },
    listTransactions: (statesFilter, producerIdFilter) =>
    {
        var results = transactionCoordinator.ListTransactions(statesFilter, producerIdFilter);
        return results.Select(t => new TransactionListingDto(t.TransactionalId, t.ProducerId, t.State)).ToList();
    },
    describeTransactions: (transactionalIds) =>
    {
        var results = transactionCoordinator.DescribeTransactions(transactionalIds);
        return results.Select(t => new TransactionDescriptionDto(
            t.TransactionalId,
            t.State,
            t.ProducerId,
            t.ProducerEpoch,
            t.TransactionTimeoutMs,
            t.TransactionStartTimeMs,
            t.Partitions,
            t.ErrorCode)).ToList();
    });

var quotaManager = app.Services.GetRequiredService<QuotaManager>();

// Bandwidth quota manager — DI singleton (always-on, toggle is internal)
var bandwidthQuotaManager = app.Services.GetRequiredService<BandwidthQuotaManager>();

var delegationTokenManager = app.Services.GetRequiredService<DelegationTokenManager>();

// Register QuotaServiceImpl with delegates wired to QuotaManager
QuotaServiceImplHolder.Instance = new QuotaServiceImpl(
    getQuotaConfig: () =>
    {
        var cfg = quotaManager.Config;
        return new QuotaConfigDto(
            cfg.Enabled,
            cfg.ProducerBytesPerSecond,
            cfg.ProducerBurstBytes,
            cfg.ConsumerBytesPerSecond,
            cfg.ConsumerBurstBytes,
            cfg.MaxThrottleTimeMs,
            cfg.ClientInactivityTimeoutMinutes);
    },
    setQuotaConfig: (enabled, producerBytesPerSecond, producerBurstBytes, consumerBytesPerSecond, consumerBurstBytes, maxThrottleTimeMs, clientInactivityTimeoutMinutes) =>
    {
        quotaManager.UpdateConfig(
            enabled,
            producerBytesPerSecond,
            producerBurstBytes,
            consumerBytesPerSecond,
            consumerBurstBytes,
            maxThrottleTimeMs,
            clientInactivityTimeoutMinutes);
    },
    describeClientQuotas: (clientId) =>
    {
        var stats = quotaManager.GetClientStats(clientId);
        if (stats == null) return null;
        return new ClientQuotaStatsDto(
            clientId,
            stats.TotalProducedBytes,
            stats.TotalFetchedBytes,
            stats.ProduceThrottleCount,
            stats.FetchThrottleCount,
            stats.AvailableProduceTokens,
            stats.AvailableFetchTokens,
            new DateTimeOffset(stats.LastActivity).ToUnixTimeMilliseconds());
    },
    listClientQuotas: () =>
    {
        return quotaManager.GetAllClientStats()
            .Select(x => new ClientQuotaStatsDto(
                x.ClientId,
                x.Stats.TotalProducedBytes,
                x.Stats.TotalFetchedBytes,
                x.Stats.ProduceThrottleCount,
                x.Stats.FetchThrottleCount,
                x.Stats.AvailableProduceTokens,
                x.Stats.AvailableFetchTokens,
                new DateTimeOffset(x.Stats.LastActivity).ToUnixTimeMilliseconds()))
            .ToList();
    });

// AclAuthorizer (DI, #59 phase 2b) — a SHARED broker-core service resolved here for the
// native gRPC SecurityServiceImpl delegates + the REST /admin/acls surface below, which
// consume it even when Kafka is off. SASL + the SCRAM stores are Kafka-only and now flow
// straight into the SecurityApiHandler DI factory, so they need no locals here.
var aclAuthorizer = app.Services.GetService<AclAuthorizer>();

// Register SecurityServiceImpl with delegates wired to AclAuthorizer
// Note: aclAuthorizer may be null if ACL is disabled, so we handle this in the delegates
SecurityServiceImplHolder.Instance = new SecurityServiceImpl(
    describeAcls: (filter) =>
    {
        if (aclAuthorizer == null)
            return [];

        var aclFilter = filter != null ? AclEnumMapper.CreateAclFilter(filter) : null;
        return aclAuthorizer.ListAcls(aclFilter)
            .Select(AclEnumMapper.ConvertToAclBindingDto)
            .ToList();
    },
    createAcls: (acls) =>
    {
        if (aclAuthorizer == null)
            // Honest instead of a fake success — the same semantics as SecurityApiHandler (SECURITY_DISABLED).
            return acls.Select(_ => AclErrorCodes.SecurityDisabled).ToList();

        var errorCodes = new List<int>();
        foreach (var acl in acls)
        {
            try
            {
                aclAuthorizer.AddAcl(new AclEntry
                {
                    Principal = acl.Principal,
                    Host = acl.Host,
                    ResourceType = AclEnumMapper.MapProtoToInternalResourceType(acl.ResourceType),
                    ResourceName = acl.ResourceName,
                    PatternType = AclEnumMapper.MapProtoToInternalPatternType(acl.PatternType),
                    Operation = AclEnumMapper.MapProtoToInternalOperation(acl.Operation),
                    Permission = AclEnumMapper.MapProtoToInternalPermission(acl.Permission)
                });
                errorCodes.Add(0); // Success
            }
            catch
            {
                errorCodes.Add(-1); // Unknown error
            }
        }
        return errorCodes;
    },
    deleteAcls: (filters) =>
    {
        if (aclAuthorizer == null)
            return filters.Select(_ => (new List<AclBindingDto>(), AclErrorCodes.SecurityDisabled)).ToList();

        var results = new List<(List<AclBindingDto> MatchingAcls, int ErrorCode)>();
        foreach (var filter in filters)
        {
            try
            {
                var aclFilter = AclEnumMapper.CreateAclFilter(filter);

                // Find matching ACLs before deletion
                var matchingAcls = aclAuthorizer.ListAcls(aclFilter)
                    .Select(AclEnumMapper.ConvertToAclBindingDto)
                    .ToList();

                // Remove matching ACLs
                aclAuthorizer.RemoveAcls(aclFilter);

                results.Add((matchingAcls, 0));
            }
            catch
            {
                results.Add(([], -1));
            }
        }
        return results;
    });

// Create dynamic broker config for runtime config modifications
var dynamicBrokerConfig = app.Services.GetRequiredService<DynamicBrokerConfig>();

// Auto-tuning: now activated as an IBrokerPlugin (SurgewaveAutoTuningBrokerPlugin) via
// BrokerPluginActivator.ActivatePlugins + ConfigureBrokerPlugins. The plugin's
// Configure() resolves BrokerMetrics, DynamicBrokerConfig and BrokerConfig from DI,
// builds AutoTuningService, starts the background loop, and maps the REST API.

// Audit logger (DI). The optional topic sink (registered in DI only when enabled)
// mirrors events into a Surgewave topic for SIEM / compliance pipelines (G13),
// riding on top of the file sink — never replacing it — so a topic-write failure
// can't drop a record. Async restore stays here post-build.
var auditLogger = app.Services.GetRequiredService<AuditLogger>();
await auditLogger.InitializeAsync();
if (config.Audit.Enabled && config.Audit.TopicSinkEnabled)
    logger.LogInformation("Audit topic sink enabled — mirroring events to {Topic}", config.Audit.TopicName);

// Deduplication manager (DI, registered only when enabled).
var deduplicationManager = app.Services.GetService<DeduplicationManager>();
if (deduplicationManager != null)
{
    metrics.RegisterDedupAccessor(() => deduplicationManager.TotalEntries);
    logger.LogInformation("Content-based deduplication enabled (window={WindowMs}ms, max={MaxEntries}/partition)",
        config.Deduplication.WindowSizeMs, config.Deduplication.MaxEntriesPerPartition);
}

// Delay index (DI, registered only when enabled).
var delayIndex = app.Services.GetService<DelayIndex>();
if (delayIndex != null)
{
    metrics.RegisterDelayAccessor(() => delayIndex.PendingCount);
    logger.LogInformation("Delayed message delivery enabled (maxDelay={MaxDelayMs}ms)",
        config.DelayDelivery.MaxDelayMs);
}

// TTL index (DI, registered only when enabled).
var ttlIndex = app.Services.GetService<TtlIndex>();
if (ttlIndex != null)
{
    metrics.RegisterTtlAccessor(() => ttlIndex.TrackedCount);
    logger.LogInformation("Per-message TTL enabled (maxTtl={MaxTtlMs}ms, defaultTtl={DefaultTtlMs}ms)",
        config.Ttl.MaxTtlMs, config.Ttl.DefaultTtlMs);
}

// Initialize broker-level DLQ manager (if enabled)
DlqManager? dlqManager = null;
if (config.BrokerDlq.Enabled)
{
    var dlqManagerLogger = app.Services.GetRequiredService<ILogger<DlqManager>>();
#pragma warning disable CA2000 // Stopped by the HostCleanup at the end of this file
    dlqManager = new DlqManager(config.BrokerDlq, logManager, delayIndex, metrics, dlqManagerLogger);
#pragma warning restore CA2000
    logger.LogInformation("Broker-level DLQ enabled (maxRetries={MaxRetries}, backoff={BackoffMs}ms, suffix={Suffix})",
        config.BrokerDlq.MaxRetries, config.BrokerDlq.RetryBackoffMs, config.BrokerDlq.TopicSuffix);
}

// Kafka wire surface (#58/#59 phase 2b): the Kafka handlers are registered as
// IKafkaRequestHandler in DI (AddKafkaRequestHandlers, pre-build, gated on
// Surgewave:Kafka:Enabled). The RequestDispatcher is built ONCE from that DI set here —
// a single startup-time branch, no per-request cost; it stays a FrozenDictionary wired
// once at startup. When Kafka is disabled the set is empty and the dispatcher stays null
// (native-only; SurgewaveBroker rejects Kafka connections at the accept path).
// NOTE: RaftApiHandler is appended here rather than DI-registered because raftNode/
// raftPersistence are post-build locals. InterBrokerApiHandler
// IS in the DI set, so the multi-broker control plane (LeaderAndIsr / AlterPartition) still
// rides the Kafka wire today; native-only is single-broker until that path is native (#60).
// #59 b5 ATOMIC FLIP: the Kafka dispatcher + wire loop live in the plugin's KafkaConnectionHandler
// (registered as IConnectionHandler when Surgewave:Kafka:Enabled). RaftApiHandler is a DI-registered
// IKafkaRequestHandler resolving the pre-registered RaftNode/RaftPersistence, so no post-build hot-add.
var kafkaConnectionHandlers = app.Services.GetServices<IConnectionHandler>();

// Get PluginDiscovery for connector plugins (available even if Connect is disabled)
var pluginDiscoveryForBroker = app.Services.GetService<PluginDiscovery>();

// Cross-topic transaction manager: registered by SurgewaveCrossTopicTransactionsBrokerPlugin
// when enabled. Resolve nullable — null when disabled, passed to SurgewaveBroker constructor.
var crossTopicTxnManager = app.Services.GetService<Kuestenlogik.Surgewave.Broker.Transactions.CrossTopicTransactionManager>();

// Create KV Bucket Manager (broker-native Key-Value Store)
var kvBucketManagerLogger = app.Services.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Broker.KeyValue.KvBucketManager>>();
// Ownership lies with the host: SurgewaveBroker.DisposeAsync does not touch the manager
// (it only passes it through into the handler graph), so the dispose belongs to the
// app stop. Before the assembly split the analyzer saw the chain interprocedurally
// and stayed quiet; now the registration makes the lifetime explicit.
#pragma warning disable CA2000 // Lifetime = process, disposed via ApplicationStopped
var kvBucketManager = new Kuestenlogik.Surgewave.Broker.KeyValue.KvBucketManager(logManager, kvBucketManagerLogger);
#pragma warning restore CA2000
app.Lifetime.ApplicationStopped.Register(kvBucketManager.Dispose);
await kvBucketManager.RestoreFromTopicsAsync(app.Lifetime.ApplicationStopping);

// Consumer lag calculation: one calculator over the shared OffsetStore
// (Kafka AND native consumers commit there). Group metadata comes from
// both coordinators; groups that only have offsets left (no active
// members) appear as "Empty".
IEnumerable<(string GroupId, string State, int MemberCount)> GetGroupInfosForLag()
{
    var result = new Dictionary<string, (string GroupId, string State, int MemberCount)>(StringComparer.Ordinal);
    foreach (var g in consumerGroupCoordinator.GetGroupSummaries())
        result[g.GroupId] = g;
    foreach (var g in nativeGroupCoordinator.ListGroups())
        result.TryAdd(g.GroupId, (g.GroupId, g.State, 0));
    foreach (var id in offsetStore.GetGroupIds())
        result.TryAdd(id, (id, "Empty", 0));
    return result.Values;
}
var lagCalculator = new Kuestenlogik.Surgewave.Core.Monitoring.DefaultLagCalculator(
    new OffsetStoreProvider(offsetStore, GetGroupInfosForLag),
    new LogManagerWatermarkProvider(logManager));

var surgewaveBroker = new SurgewaveBroker(config, logManager, recordBatchSerializer, nativeGroupCoordinator, transactionCoordinator, quotaManager, metrics, brokerLogger, connectionHandlers: kafkaConnectionHandlers, pluginDiscovery: pluginDiscoveryForBroker, dlqManager: dlqManager, crossTopicTxnManager: crossTopicTxnManager, kvBucketManager: kvBucketManager, lagCalculator: lagCalculator, loggerFactory: app.Services.GetRequiredService<ILoggerFactory>());
surgewaveBroker.SetPartitionLeadership(app.Services.GetRequiredService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>());
surgewaveBroker.SetCommitGate(app.Services.GetRequiredService<Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate>());

// #272 — the native answers that describe the cluster describe it, not this broker alone.
surgewaveBroker.SetClusterView(clusterView);
// #132 — the rack-aware assignor asks where the partitions' replicas are.
consumerGroupV2Coordinator.SetClusterView(clusterView);
// #297 — an election asked for over the native protocol is held by the controller.
surgewaveBroker.SetLeaderElector(clusterController);
surgewaveBroker.SetDynamicConfig(dynamicBrokerConfig);

// Publish the broker as the Surgewave stream handler so alternative transports
// (QUIC, shared memory, ...) can pump connections into the shared pipeline.
// The handler auto-detects Surgewave-native vs Kafka from the first 4 bytes on
// the stream, so transports don't need to know which protocol is inside.
Kuestenlogik.Surgewave.Protocol.SurgewaveStreamHandlerHolder.Instance = surgewaveBroker;

// What the broker does when it is told to stop, in this order and while the host still runs (#304): it hands its
// partitions to the brokers that stay, ends its client listener and has its connections answer what they have read,
// and then gives up the controller's office — after the requests, since one of them may need it. The hand-over was
// started by a handler of Ctrl+C alone, beside the host's own stop: a SIGTERM never ran it, and after a Ctrl+C the
// host was stopped and disposed while it was still under way, so its last lines were logged to a disposed event log.
app.Lifetime.ApplicationStopping.Register(() =>
{
    try
    {
        var result = shutdownOrchestrator.InitiateGracefulShutdownAsync(
            drainRequests: () => surgewaveBroker.DisposeAsync().AsTask(), ct: CancellationToken.None).GetAwaiter().GetResult();
        if (result.Success)
        {
            logger.LogInformation(
                "Graceful shutdown completed: {Transferred} partitions transferred in {Duration:F1}s",
                result.PartitionsTransferred, result.Duration.TotalSeconds);
        }
        else
        {
            logger.LogWarning(
                "Graceful shutdown completed with warnings: {Warnings}",
                string.Join("; ", result.Warnings));
        }
    }
    catch (Exception ex)
    {
        logger.LogWarning(ex, "Graceful shutdown failed, proceeding with hard shutdown");
    }

    surgewaveBroker.DisposeAsync().AsTask().GetAwaiter().GetResult();
});

// Register GraphQL broker service (needs LogManager, serializer, and group coordinator).
// FeatureId literal matches the FeatureId the GraphQL plugin declares for itself.
if (activatedFeatures.Contains("Surgewave.Api.GraphQL"))
{
    var graphqlBrokerServiceLogger = app.Services.GetRequiredService<ILogger<Kuestenlogik.Surgewave.Api.GraphQL.Services.GraphQLBrokerService>>();
    var graphqlBrokerService = new Kuestenlogik.Surgewave.Api.GraphQL.Services.GraphQLBrokerService(
        logManager,
        payloadProducer,
        listGroups: () => nativeGroupCoordinator.ListGroups()
            .Select(g => new Kuestenlogik.Surgewave.Api.GraphQL.Services.GroupInfoDto(g.GroupId, g.State, 0, g.ProtocolType))
            .ToList(),
        getClusterInfo: () => new Kuestenlogik.Surgewave.Api.GraphQL.Services.ClusterInfoDto(
            config.BrokerId, config.Host, config.Port,
            logManager.KnownTopics().Count,
            logManager.KnownTopics().Sum(t => t.PartitionCount)),
        graphqlBrokerServiceLogger,
        clusterView);
    GraphQLBrokerServiceHolder.Instance = graphqlBrokerService;
}

// Start replication components, in the order a Raft node needs (#275, #270): the node reads the term, the vote and
// the log it persisted, then the replication port opens, then the node looks for its peers and starts its elections.
// A request that reaches the port is so answered from what the node persisted, and the peers find the port open when
// they look for this broker. The port used to open only after the node's start, which waited for a peer first: brokers
// started together each waited the 30 s of the peer discovery for a port none of them had opened yet.
await clusterController.LoadAsync(CancellationToken.None);
await replicationServer.StartAsync(CancellationToken.None);
await clusterController.StartAsync(CancellationToken.None);
await replicaManager.StartAsync(CancellationToken.None);

// #121 — started after the controller, so the health map is seeded from a cluster state that
// already knows the configured peers. With no peers it idles: the send loop skips self and finds
// nothing else.
await heartbeatManager.StartAsync(CancellationToken.None);

// #60 Inc6b — start the native lifecycle loop (registers with the controller + heartbeats). Stopped
// on ApplicationStopping so it no longer heartbeats over the connection pool during teardown.
await lifecycleLoop.StartAsync(app.Lifetime.ApplicationStopping);
app.Lifetime.ApplicationStopping.Register(() => lifecycleLoop.DisposeAsync().AsTask().GetAwaiter().GetResult());
app.Lifetime.ApplicationStopping.Register(() => heartbeatManager.DisposeAsync().AsTask().GetAwaiter().GetResult());

// What asks whether a broker has gone silent (#325): the embedded runtime started it and this host did not, so a
// broker that crashed stayed unfenced here for good. It decides only while this broker is the controller.
// Disposed via the ApplicationStopping registration, as the loop above.
#pragma warning disable CA2000
var sessionSweeper = new BrokerSessionSweeper(
    membershipService,
    TimeSpan.FromMilliseconds(clusteringConfig.NativeSessionTimeoutMs),
    app.Services.GetRequiredService<ILogger<BrokerSessionSweeper>>());
#pragma warning restore CA2000
sessionSweeper.Start();
app.Lifetime.ApplicationStopping.Register(() => sessionSweeper.DisposeAsync().AsTask().GetAwaiter().GetResult());

logger.LogInformation("Replication components started (Controller: {IsController})", clusterController.IsController);

// The startup handshake (#250). A broker that has just started holds its metadata log and has applied none of it:
// until its Raft node leads or follows a leader it knows no topic, no config and no controller, and a client it let
// in was told that a topic created before the restart does not exist, or was given the topic without a config
// change made after its creation. So the client listener is bound here, as it was — a port that is taken shows at
// once — and its connections are accepted only once the broker has caught up: a client that comes earlier waits in
// the listen backlog and is answered when the broker can answer, and the ready line below waits for the same. The
// replication port has been listening since before the Raft node's start: the node catches up over it. As a Kafka broker in
// KRaft mode, a broker that reaches no quorum stays not ready for as long as that lasts, or for as long as
// Surgewave:InitialBrokerRegistrationTimeoutMs gives it (#263); its Raft node logs every election it loses.
var metadataCaughtUp = clusterController.WaitForMetadataCaughtUpAsync(app.Lifetime.ApplicationStopping);
if (!metadataCaughtUp.IsCompleted)
{
    logger.LogInformation("Catching up with the metadata log; clients on {Host}:{Port} are answered once that is done", config.Host, config.Port);
    _ = new CatchUpDeadline(TimeSpan.FromMilliseconds(config.InitialBrokerRegistrationTimeoutMs), app.Lifetime, logger).WatchAsync(metadataCaughtUp);
}

var brokerTask = Task.Run(() => surgewaveBroker.StartAsync(metadataCaughtUp, CancellationToken.None));

// What in this host is a client of the broker — the embedded Connect worker — starts on this signal and not as a step
// of the start below (#268): the start is what brings the signal about.
app.Services.GetRequiredService<ClientListenerSignal>().Follow(surgewaveBroker.WaitUntilAcceptingAsync(app.Lifetime.ApplicationStopping));

// What the listener actually speaks is decided by the plugins that activated, not by the config
// flag: with Protocol.Kafka absent from plugins/ the flag is still true, but no Kafka connection
// handler is registered and a Kafka peer is closed on the magic-byte probe (#61). Reporting the
// flag here would tell an operator "Kafka listener started" while every Kafka client is silently
// dropped, so report the activation instead — and say so when the two disagree.
if (kafkaProtocolActive)
{
    logger.LogInformation("Kafka wire protocol listener on {Host}:{Port}", config.Host, config.Port);
}
else if (config.Kafka.Enabled)
{
    logger.LogWarning(
        "Kafka is enabled in configuration but no Kafka protocol plugin is installed — the broker listens native-only on {Host}:{Port} and will close Kafka clients. Install the plugin (plugins/kuestenlogik.surgewave.protocol.kafka) or set Surgewave:Kafka:Enabled=false.",
        config.Host, config.Port);
}
else
{
    logger.LogInformation("Native-only listener on {Host}:{Port} (Kafka wire disabled)", config.Host, config.Port);
}

app.MapGrpcService<ProducerServiceImpl>();
app.MapGrpcService<ConsumerServiceImpl>();
app.MapGrpcService<TopicServiceImpl>();
app.MapGrpcService<AdminServiceImpl>();
app.MapGrpcService<ConsumerGroupServiceImpl>();
app.MapGrpcService<ClusterServiceImpl>();
app.MapGrpcService<TransactionServiceImpl>();
app.MapGrpcService<QuotaServiceImpl>();
app.MapGrpcService<SecurityServiceImpl>();
app.MapGrpcReflectionService().WithMetadata(new ActsAs(HttpMethods.Get));
// The calls that take a stream from the client, which JSON transcoding does not carry (#352).
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(30) });
app.MapGrpcOverWebSocket(config.Security.WebSocketOrigins);
// The Bowire workbench is deliberately NOT mapped here. It ships as the
// Surgewave.Diagnostics.Bowire plugin, which brings Bowire itself plus the
// surgewave:// protocol adapter and maps /bowire from its own Configure().
// Two consequences worth stating: a broker with no plugin installed exposes no
// workbench at all, which is the point — whether a debugging surface exists on
// a host is now a deployment decision rather than a config switch someone can
// flip in production. And this file must not map /bowire even conditionally:
// the route would collide with the plugin's and turn every request into a 500.
app.MapPrometheusScrapingEndpoint();

// Schema Registry endpoint mapping and gRPC holder init are handled by
// SurgewaveSchemaRegistryBrokerPlugin.Configure() via BrokerPluginActivator.ConfigureBrokerPlugins.
// When Schema Registry is disabled, initialize the gRPC holder with no-op delegates so
// gRPC clients get a clean Unavailable error instead of a null-ref.
if (!builder.Configuration.GetValue("Surgewave:SchemaRegistry:Enabled", true))
{
    SchemaRegistryServiceImplHolder.Instance = new SchemaRegistryServiceImpl(
        listSubjects: (_) => [],
        getSubjectVersions: (_, _) => [],
        registerSchema: (_, _, _, _) => throw new RpcException(new Grpc.Core.Status(Grpc.Core.StatusCode.Unavailable, "Schema Registry is disabled")),
        getSchemaById: (_) => null,
        getSchemaByVersion: (_, _) => null,
        deleteSubject: (_, _) => [],
        deleteSchemaVersion: (_, _, _) => null,
        checkCompatibility: (_, _, _, _, _) => new CompatibilityResultDto(true, null),
        getCompatibilityConfig: (_) => 0,
        setCompatibilityConfig: (_, level) => level,
        getSchemaTypes: () => []);
}

// Connect: connector discovery, gRPC holder and REST API mapping are handled by
// SurgewaveConnectBrokerPlugin.ConfigureAsync() via BrokerPluginActivator.ConfigureBrokerPluginsAsync; the worker and
// the pipeline orchestrator start once the broker accepts clients (#268). When Connect is disabled, set the
// gRPC holder to no-op delegates so clients get a clean Unavailable error.
if (!config.Connect.Enabled)
{
    ConnectServiceImplHolder.Instance = new ConnectServiceImpl(
        listConnectors: () => [],
        getConnector: _ => null,
        createConnector: (_, _) => throw new RpcException(new Grpc.Core.Status(Grpc.Core.StatusCode.Unavailable, "Kafka Connect is not enabled. Set Surgewave:Connect:Enabled=true in appsettings.json")),
        deleteConnector: _ => Task.CompletedTask,
        updateConnectorConfig: (_, _) => throw new RpcException(new Grpc.Core.Status(Grpc.Core.StatusCode.Unavailable, "Kafka Connect is not enabled")),
        restartConnector: (_, _, _) => Task.CompletedTask,
        pauseConnector: _ => Task.CompletedTask,
        resumeConnector: _ => Task.CompletedTask,
        restartConnectorTask: (_, _) => Task.CompletedTask,
        listConnectorPlugins: (_, _) => []);

    // Only here: with Connect enabled the plugin maps the service itself, and a second mapping made every
    // transcoded Connect route match two endpoints (#211).
    app.MapGrpcService<ConnectServiceImpl>();
}

// Health check endpoints (Kubernetes ready/live probes)
app.MapHealthChecks("/health", new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
{
    ResponseWriter = async (context, report) =>
    {
        context.Response.ContentType = "application/json";
        var response = new
        {
            status = report.Status.ToString(),
            timestamp = DateTime.UtcNow,
            broker_id = config.BrokerId,
            topics_count = clusterState.Topics.Count,
            brokers_count = clusterState.Brokers.Count,
            raft_state = raftNode?.State.ToString(),
            raft_leader_id = raftNode?.LeaderId
        };
        await context.Response.WriteAsJsonAsync(response);
    }
});

// Liveness probe - just checks if the app is running
app.MapHealthChecks("/health/live", new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
{
    Predicate = _ => false // Don't run any checks, just return healthy if app is running
});

// Readiness probe - checks if the app is ready to serve traffic
app.MapHealthChecks("/health/ready");

// Configure activated protocol plugins (endpoint mapping, middleware)
BrokerPluginActivator.ConfigureProtocols(app, app.Services, activatedProtocols);

// Map Audit REST API
app.MapSurgewaveAudit(auditLogger);
logger.LogInformation("  - Audit API:           {Host}:{GrpcPort}/admin/audit", config.Host, config.GrpcPort);

// Map ACL REST API
if (aclAuthorizer != null)
{
    app.MapSurgewaveAcl(aclAuthorizer);
    logger.LogInformation("  - ACL API:             {Host}:{GrpcPort}/admin/acls", config.Host, config.GrpcPort);
}

// Map Quota REST API
app.MapSurgewaveQuota(quotaManager);
logger.LogInformation("  - Quota API:           {Host}:{GrpcPort}/admin/quotas", config.Host, config.GrpcPort);

// Map Bandwidth Quota REST API (always-on — the manager handles the enabled/disabled toggle internally)
app.MapSurgewaveBandwidthQuota(bandwidthQuotaManager);
logger.LogInformation("  - Bandwidth Quota API: {Host}:{GrpcPort}/api/quotas/bandwidth{Suffix}",
    config.Host, config.GrpcPort, config.BandwidthQuota.Enabled ? "" : " (disabled)");

// Map Message Browser REST API (read + produce + offset-for-timestamp)
app.MapMessageBrowser(logManager, payloadProducer);
logger.LogInformation("  - Message Browser:     {Host}:{GrpcPort}/admin/messages", config.Host, config.GrpcPort);

// Map Queue Inspector REST API (QueueViewManager is always-on)
app.MapSurgewaveQueue(app.Services.GetRequiredService<QueueViewManager>());
logger.LogInformation("  - Queue API:           {Host}:{GrpcPort}/api/queue", config.Host, config.GrpcPort);

// Map Consumer-Lag REST API (Lag-Dashboard + Offset-Reset in Control)
int GetActiveMemberCount(string groupId)
{
    var kafkaMembers = consumerGroupCoordinator.GetGroupSummaries()
        .FirstOrDefault(g => g.GroupId == groupId).MemberCount;
    var nativeGroup = nativeGroupCoordinator.DescribeGroup(groupId);
    return kafkaMembers + (nativeGroup?.Members.Count ?? 0);
}
app.MapConsumerLag(lagCalculator, offsetStore, logManager, GetActiveMemberCount);
logger.LogInformation("  - Consumer Lag API:    {Host}:{GrpcPort}/api/consumer-groups/lag", config.Host, config.GrpcPort);

// Map SQL Query REST API
Kuestenlogik.Surgewave.Broker.Sql.SqlRestApi.MapSqlRestApi(app);
logger.LogInformation("  - SQL Query API:       {Host}:{GrpcPort}/api/sql", config.Host, config.GrpcPort);

// Cross-Topic Transaction REST API: mapped by SurgewaveCrossTopicTransactionsBrokerPlugin.Configure()

// Map Online Partition Reassignment REST API — all components from DI
var reassignmentConfig = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentConfig>();
var reassignmentPlanner = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentPlanner>();
var reassignmentManagerForApi = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentManager>();
var reassignmentExecutor = app.Services.GetRequiredService<Kuestenlogik.Surgewave.Clustering.Reassignment.ReassignmentExecutor>();
_ = reassignmentManagerForApi.StartAsync(app.Lifetime.ApplicationStopping);
_ = reassignmentExecutor.StartAsync(app.Lifetime.ApplicationStopping);
app.MapSurgewaveReassignment(reassignmentExecutor, reassignmentPlanner, reassignmentConfig);
logger.LogInformation("  - Reassignment API:    {Host}:{GrpcPort}/api/partitions/reassign, /balance, /decommission/*", config.Host, config.GrpcPort);

// Map Rolling Upgrade REST API
app.MapRollingUpgrade(clusterState, clusteringConfig, shutdownOrchestrator, versionCompatibilityChecker);
logger.LogInformation("  - Rolling Upgrade API: {Host}:{GrpcPort}/api/cluster/version, /api/cluster/upgrade/*", config.Host, config.GrpcPort);

// Auto-Tuning: REST API mapping is handled by SurgewaveAutoTuningBrokerPlugin.Configure()
// via the BrokerPluginActivator.ConfigureBrokerPlugins call below.

// Cruise Control: now activated as an IBrokerPlugin (SurgewaveCruiseControlBrokerPlugin)
// via BrokerPluginActivator.ActivatePlugins + ConfigureBrokerPlugins. The plugin's
// Configure() resolves ClusterState, ReassignmentPlanner, ReassignmentExecutor from
// DI, builds CruiseControlService, starts the background loop, and maps the REST API.

// Live config validation endpoint — answers 'does the config the broker is actually
// running on still validate?' against every IValidatableConfig type discoverable in
// the loaded assemblies (broker + protocol plugins + broker plugins).
app.MapConfigValidation();
logger.LogInformation("  - Config Validate API: {Host}:{GrpcPort}/api/config/validate", config.Host, config.GrpcPort);

app.MapLicenseApi(license, activatedPlugins);
logger.LogInformation("  - License API:        {Host}:{GrpcPort}/api/license", config.Host, config.GrpcPort);

// Configure activated broker plugins (endpoint mapping, middleware)
await BrokerPluginActivator.ConfigureBrokerPluginsAsync(app, app.Services, activatedPlugins);
foreach (var bp in activatedPlugins)
    logger.LogInformation("  - {Plugin} API:  active", bp.DisplayName);

// Map Intent-Based Configuration REST API
var intentEngine = new Kuestenlogik.Surgewave.Broker.IntentConfig.IntentConfigEngine();
app.MapIntentConfig(intentEngine);
logger.LogInformation("  - Intent Config API:   {Host}:{GrpcPort}/api/intent", config.Host, config.GrpcPort);

// Map KV Store & Object Store REST API
app.MapSurgewaveKv(kvBucketManager);
logger.LogInformation("  - KV Store API:        {Host}:{GrpcPort}/api/kv/buckets, /api/kv/objects", config.Host, config.GrpcPort);

// Map Plugin REST API (upload, download, list)
var pluginPackageManager = new Kuestenlogik.Surgewave.Plugins.Packaging.PluginPackageManager();
var pluginPackageCacheDir = Path.Combine(config.DataDirectory, "plugin-packages");
var pluginDiscoveryForApi = app.Services.GetService<Kuestenlogik.Surgewave.Plugins.PluginDiscovery>();
var uploadVerifier = app.Services.GetService<Kuestenlogik.Surgewave.Plugins.Packaging.ISppSigner>();
var signerOptions = app.Services.GetService<Microsoft.Extensions.Options.IOptions<Kuestenlogik.Surgewave.Plugins.Packaging.Hosting.SignerOptions>>()?.Value;
app.MapSurgewavePlugins(
    pluginPackageManager,
    config.Connect.PluginsDirectory,
    pluginPackageCacheDir,
    pluginDiscoveryForApi,
    verifier: uploadVerifier,
    requireSigned: signerOptions?.RequireSignedPackages ?? false);
app.MapSurgewaveTrustedKeys(signerOptions);
var repositoryStore = new Kuestenlogik.Surgewave.Plugins.Repository.RepositoryStore(
    Path.Combine(config.DataDirectory, "surgewave-repositories.json"));
// Hydrate the broker's marketplace-search repositories from the canonical
// store so the operator's /plugins/sources edits actually flow into the
// SearchPlugins Native op. Without this, the manager keeps the hard-coded
// NuGet.org default and the Control's marketplace browse silently ignores
// configured feeds. MVP: startup-only sync — live re-sync on store mutate
// is a follow-up.
surgewaveBroker.ConnectorRepositoryManager.SyncFromStore(repositoryStore);
app.MapSurgewaveRepositories(repositoryStore);
logger.LogInformation("  - Plugin API:          {Host}:{GrpcPort}/api/plugins", config.Host, config.GrpcPort);

// Prometheus HTTP service discovery endpoint
// Returns targets in Prometheus HTTP SD format: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#http_sd_config
app.MapGet("/sd-targets", () =>
{
    var targets = new List<string>();

    // Add known brokers from cluster state
    foreach (var broker in clusterState.Brokers.Values)
    {
        targets.Add($"{broker.Host}:{config.GrpcPort}");
    }

    // Always include self if not already in list
    var selfTarget = $"{config.Host}:{config.GrpcPort}";
    if (!targets.Contains(selfTarget))
    {
        targets.Add(selfTarget);
    }

    return Results.Ok(new[]
    {
        new
        {
            targets,
            labels = new Dictionary<string, string>
            {
                ["cluster"] = "surgewave-raft",
                ["job"] = "surgewave-broker"
            }
        }
    });
});

// Geo-replication: now activated as an IBrokerPlugin (SurgewaveGeoReplicationBrokerPlugin).

// Enterprise plugin: Kuestenlogik.Surgewave.Replication
// Active-active multi-DC replication and Cluster Linking require the Kuestenlogik.Surgewave.Replication package.

logger.LogInformation("gRPC server started on port {GrpcPort}", config.GrpcPort);

// Cleartext is said at every start (#269): a broker without a certificate serves this endpoint without TLS, and
// that is to be a choice the operator has seen. gRPC needs HTTP/2, which a cleartext endpoint serves only alone,
// so it is on the second endpoint then (#276).
var grpcEndpointUrl = app.Configuration[Kuestenlogik.Surgewave.Broker.Hosting.BrokerEndpoints.GrpcUrlKey];
var cleartextGrpcPort = Kuestenlogik.Surgewave.Broker.Hosting.BrokerEndpoints.CleartextGrpcPort(app.Configuration);
if (grpcEndpointUrl is null || !grpcEndpointUrl.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
{
    logger.LogWarning(
        "REST, /health and /metrics are served without TLS on port {GrpcPort}, gRPC {CleartextGrpc}. To serve them "
        + "over HTTPS set Surgewave:GrpcUseTls=true and Surgewave:GrpcCertificatePath (docs/deployment/tls.md).",
        config.GrpcPort,
        cleartextGrpcPort is { } port
            ? $"over HTTP/2 without TLS on port {port}"
            : "is not served: no endpoint is set to HTTP/2 alone");
}
else if (!System.Net.Quic.QuicListener.IsSupported)
{
    // Kestrel leaves HTTP/3 out without a word where the host has no QUIC, as the container image (#280).
    logger.LogInformation("HTTP/3 is not served: this host has no QUIC (libmsquic on Linux). HTTP/1.1 and HTTP/2 are.");
}

// Ready is said from here, after every plugin is configured — a plugin that fails on the way never gets this far —
// and once the broker accepts its clients, which it does when it has caught up with the metadata log (#250).
// Not awaited: the HTTP port below comes up meanwhile, with the liveness probe and the metrics on it. The embedded
// Connect worker is not waited for (#268): it is a client of this broker and starts on the same signal, saying
// "Pipeline Orchestration framework started" when it has; if it cannot start, it stops the broker.
_ = AnnounceReadyAsync();
async Task AnnounceReadyAsync()
{
    try
    {
        await surgewaveBroker.WaitUntilAcceptingAsync(app.Lifetime.ApplicationStopping).ConfigureAwait(false);
    }
    catch (OperationCanceledException)
    {
        // Stopped before it caught up: it never was ready.
        return;
    }
    catch (Exception ex)
    {
        // A broker no client reaches is of no use to anyone, and nothing here tries the port again (#263).
        logger.LogCritical(ex, "The client listener on {Host}:{Port} did not start; stopping the broker", config.Host, config.Port);
        Environment.ExitCode = 1;
        app.Lifetime.StopApplication();
        return;
    }

    logger.LogInformation("Surgewave broker ready to accept connections");
    if (kafkaProtocolActive)
        logger.LogInformation("  - Kafka wire protocol: {Host}:{Port}", config.Host, config.Port);
    else
        logger.LogInformation("  - Native protocol only: {Host}:{Port} (Kafka wire disabled)", config.Host, config.Port);
    logger.LogInformation("  - gRPC API:            {Host}:{GrpcPort}", config.Host, cleartextGrpcPort ?? config.GrpcPort);
    logger.LogInformation("  - REST API:            {Host}:{GrpcPort}", config.Host, config.GrpcPort);
    logger.LogInformation("  - Metrics:             {Host}:{GrpcPort}/metrics", config.Host, config.GrpcPort);
    foreach (var proto in activatedProtocols)
        logger.LogInformation("  - {Protocol}:  port {Port}", proto.DisplayName, proto.DefaultPort > 0 ? proto.DefaultPort : "shared");
    // Schema Registry startup log is now emitted by SurgewaveSchemaRegistryBrokerPlugin.Configure()
    logger.LogInformation("Press Ctrl+C to shutdown");
}

// The host is started, waited for and stopped here, and disposed at the very end of this file: RunAsync disposes
// it as it returns, and everything below then ran — and logged — without the host's logging. On Windows the event
// log refuses that with an ObjectDisposedException, which ended the process with 0xE0434352 instead of 0 (#304).
// Ctrl+C and SIGTERM are the host's to take; what the broker does on them is registered on ApplicationStopping.
var failed = false;
try
{
    await app.StartAsync();
    await app.WaitForShutdownAsync();
    logger.LogInformation("Broker shutdown completed");
}
catch (Exception ex)
{
    // What was started is cleaned up below all the same.
    logger.LogCritical(ex, "Fatal error occurred");
    failed = true;
}

// Cleanup — dispose plugins first (they may hold connections/background services)
await BrokerPluginActivator.DisposeBrokerPluginsAsync(activatedPlugins, logger);
// The container disposes what it created once more with the host, at the end of this file, and finds it stopped (#311).
// ClusterLinkManager, ConnectWorker and AutoTuningService are stopped by the plugins that own them.
var clean = await new HostCleanup(logger)
    // Nothing moves a partition while its broker goes, and no request is answered from what is stopped next.
    .Then(reassignmentExecutor)
    .Then(reassignmentManagerForApi)
    .Then(surgewaveBroker)
    // The metadata log is closed before the ones that write to it, so they write nothing into the next start's log.
    .Then(raftNode)
    .Then(raftTransport)
    .Then(replicationServer)
    .Then(replicaManager)
    .Then(clusterController)
    // What reads and writes the partitions' logs, and then the logs.
    .Then(tieredStorageManager)
    .ThenDispose(deduplicationManager)
    .ThenDispose(delayIndex)
    .ThenDispose(ttlIndex)
    .ThenDispose(dlqManager)
    .ThenDispose(quotaManager)
    .ThenDispose(bandwidthQuotaManager)
    .ThenDispose(metrics)
    .ThenDispose(offsetStore)
    .ThenDispose(logManager)
    .RunAsync();
failed |= !clean;

logger.LogInformation("Surgewave broker stopped");

// Last: the host, its services and its logging.
await app.DisposeAsync();

// 0, unless the host failed, or a part of it that started beside the broker failed and stopped the broker for it:
// the embedded Connect worker says so through the process's exit code (#268).
return failed ? 1 : Environment.ExitCode;

// ACL enum mapping functions moved to AclEnumMapper class in Startup folder
