using Kuestenlogik.Surgewave.Client.Security;
using Grpc.Core;
using Kuestenlogik.Surgewave.Broker.EmbeddedConnect;
using Kuestenlogik.Surgewave.Broker.Hosting;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using TopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Connect;
using Kuestenlogik.Surgewave.Plugins.Packaging;
using Kuestenlogik.Surgewave.Connect.Pipelines;
using Kuestenlogik.Surgewave.Connect.Pipelines.Chat;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Startup;

/// <summary>
/// <see cref="IBrokerPlugin"/> that activates the Kafka Connect framework inside the broker:
/// local Surgewave client, <see cref="ConnectWorker"/>, <see cref="PipelineOrchestrator"/>,
/// gRPC service holder, and the Pipeline REST API at <c>/api/pipelines</c>.
///
/// <para>
/// The worker is a client of the broker it runs in, so it starts once that broker accepts clients, beside the host's
/// start and not as a step of it (#268). <see cref="ConfigureAsync"/> maps the endpoints, which a host can only do
/// before it starts, and returns; the client connection, the worker and the pipelines follow on the listener's accept
/// signal. It used to do all of it before the host went on: a broker accepts clients only once it has caught up with
/// its metadata log, so one that waited for a quorum waited inside this plugin, with its HTTP port unbound and its
/// liveness probe unanswered, and one whose worker waited for a topic was never ready. Until the worker has started,
/// the Connect and pipeline endpoints answer 503.
/// </para>
/// <para>
/// In a cluster one broker runs the worker, the leader of the config topic's partition, and the others pass the
/// requests of the Connect and pipeline API on to it (#282). When that broker goes, the partition's next leader starts
/// the worker with the connectors and pipelines that are stored.
/// </para>
/// </summary>
public sealed class SurgewaveConnectBrokerPlugin : IBrokerPlugin, IAsyncDisposable
{
    /// <inheritdoc />
    public string FeatureId => "Surgewave.Connect";

    /// <inheritdoc />
    public string DisplayName => "Kafka Connect";

    /// <inheritdoc />
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>("Surgewave:Connect:Enabled", false);

    /// <inheritdoc />
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
    {
        // ConnectWorkerConfig from broker config
        services.AddSingleton(sp =>
        {
            var brokerConfig = sp.GetRequiredService<BrokerConfig>();
            var cfg = sp.GetRequiredService<IConfiguration>();
            return new ConnectWorkerConfig
            {
                BootstrapServers = brokerConfig.LocalListenerAddress(),
                Sasl = SaslOptions.From(brokerConfig.Connect.SaslMechanism, brokerConfig.Connect.SaslUsername, brokerConfig.Connect.SaslPassword),
                GroupId = brokerConfig.Connect.GroupId,
                ConfigTopic = brokerConfig.Connect.ConfigTopic,
                OffsetsTopic = brokerConfig.Connect.OffsetsTopic,
                StatusTopic = brokerConfig.Connect.StatusTopic,
                InternalTopicReplicationFactor = EmbeddedConnectInCluster.StoreReplicationFactor(brokerConfig),
                PluginsDirectory = cfg.GetValue<string>("Surgewave:Connect:PluginsDirectory")
                    ?? brokerConfig.Connect.PluginsDirectory ?? ""
            };
        });

        services.AddSingleton<PluginLoader>();
        services.AddSingleton<PluginDiscovery>();
        services.AddSurgewavePipelines();
    }

    private static readonly TimeSpan RetryPause = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(10);

    // The worker while it runs here; before, the Connect service answers UNAVAILABLE, which REST transcodes to 503.
    private volatile ConnectRun? _run;

    private readonly CancellationTokenSource _stopping = new();

    // How the broker calls the one that runs the worker.
    private HttpClient? _peers;

    private ConnectWorker Worker() => _run?.Worker
        ?? throw new RpcException(new Status(StatusCode.Unavailable, _withoutUser ? NeedsAUser : "The Connect worker has not started yet"));

    private const string NeedsAUser =
        "The Connect worker is off: this broker checks who its clients are. Set Surgewave:Connect:SaslUsername and SaslPassword to a user of the broker (docs/security/sasl.md)";

    private volatile bool _withoutUser;

    /// <inheritdoc />
    public Task ConfigureAsync(object host, IServiceProvider services)
    {
        var app = (WebApplication)host;
        var config = services.GetRequiredService<BrokerConfig>();
        var connectConfig = services.GetRequiredService<ConnectWorkerConfig>();
        var programLogger = services.GetRequiredService<ILogger<Program>>();

        // Discover connectors from plugins directory
        var pluginDiscovery = services.GetRequiredService<PluginDiscovery>();
        // Scan every connector scope, not one working-directory-relative path. The
        // configured value still wins and still means that directory alone.
        var connectorDirectories = SurgewaveConnectorDirectories.SearchOrder(
            connectConfig.PluginsDirectory);

        foreach (var directory in connectorDirectories)
        {
            if (!Directory.Exists(directory)) continue;

            app.Logger.LogInformation("Scanning for connectors: {Directory}", directory);
            pluginDiscovery.DiscoverPlugins(directory, useDefaultContext: false);
        }

        // Wire gRPC service holder. The service is resolved once, so it is this one from the start and reaches the
        // worker through Worker(), which refuses until the worker has started.
        ConnectServiceImplHolder.Instance = new ConnectServiceImpl(
            listConnectors: () => Worker().ListConnectors().ToList(),
            getConnector: name =>
            {
                var info = Worker().GetConnectorStatus(name);
                if (info == null) return null;
                return new ConnectorInfoDto(
                    info.Name, info.Type, info.State, info.WorkerId,
                    new Dictionary<string, string>(info.Config),
                    info.Tasks.Select(t => new TaskStatusDto(t.Id, t.State, t.WorkerId, null)).ToList());
            },
            createConnector: async (name, cfg) =>
            {
                var connectorClass = cfg.GetValueOrDefault("connector.class")
                    ?? throw new RpcException(new Status(StatusCode.InvalidArgument, "Missing connector.class"));
                return await Worker().CreateConnectorAsync(name, connectorClass, cfg);
            },
            deleteConnector: name => Worker().StopConnectorAsync(name),
            updateConnectorConfig: async (name, cfg) =>
            {
                var worker = Worker();
                if (worker.GetConnectorStatus(name) is null) return null;
                await worker.ReplaceConnectorConfigAsync(name, cfg);
                var info = worker.GetConnectorStatus(name);
                if (info == null) return null;
                return new ConnectorInfoDto(
                    info.Name, info.Type, info.State, info.WorkerId,
                    new Dictionary<string, string>(info.Config),
                    info.Tasks.Select(t => new TaskStatusDto(t.Id, t.State, t.WorkerId, null)).ToList());
            },
            restartConnector: (name, _, _) => Worker().RestartConnectorAsync(name),
            pauseConnector: name => Worker().PauseConnectorAsync(name),
            resumeConnector: name => Worker().ResumeConnectorAsync(name),
            restartConnectorTask: (connector, taskId) => Worker().RestartTaskAsync(connector, taskId),
            listConnectorPlugins: (includeSink, includeSource) =>
            {
                return pluginDiscovery.GetAllPlugins()
                    .Where(p => (includeSink && p.Type.Equals("sink", StringComparison.OrdinalIgnoreCase)) ||
                               (includeSource && p.Type.Equals("source", StringComparison.OrdinalIgnoreCase)) ||
                               (!includeSink && !includeSource))
                    .Select(p => new ConnectorPluginDto(p.Class, p.Type, p.Version))
                    .ToList();
            });

        // REST + gRPC, mapped now: a host maps its endpoints before it starts. /api/pipelines (+ /chat) answers 503
        // until the orchestrator is there.
        app.MapGrpcService<ConnectServiceImpl>();
        app.MapSurgewavePipelines();
        app.MapSurgewavePipelineChat();

        // Behind the gates of the host, which are in the pipeline already, and ahead of every endpoint.
        var clusterState = services.GetRequiredService<ClusterState>();
        _peers = PeerHttpEndpoints.CreateClient(config, app.Configuration);
        var forwarding = new ConnectForwarding(_peers,
            grpc => WorkerElsewhere(config, clusterState, grpc), services.GetRequiredService<ILogger<ConnectForwarding>>());
        app.Use((context, next) => forwarding.InvokeAsync(context, next));
        app.Logger.LogInformation("Pipeline REST API mapped at /api/pipelines (+ /chat)");

        programLogger.LogInformation("  - Connect API:         {Host}:{GrpcPort}/connectors (gRPC + REST + Pipelines)",
            config.Host, config.GrpcPort);

        // Not awaited: the host goes on to bind its HTTP port and to say ready without the worker.
        var running = RunOnceTheBrokerAcceptsAsync(app, services, pluginDiscovery, clusterState, _stopping.Token);
        // Registered after the broker's own, so called before it: the connectors stop while the broker still takes
        // what they have to flush and to commit.
        app.Lifetime.ApplicationStopping.Register(() =>
        {
            _stopping.Cancel();
            running.GetAwaiter().GetResult();
        });
        return Task.CompletedTask;
    }

    /// <summary>
    /// Runs the worker and the pipelines whenever it is this broker's turn, once the broker accepts clients. On a
    /// single broker a start that fails stops the broker, as it did when it was a step of the host's start: a broker
    /// that runs with Connect enabled and no worker would answer for connectors it does not run. The exception is a worker
    /// that a secured broker was given no user for: Connect stays off and says why. A broker of a cluster
    /// has more to do than that, and what a start fails for there is often another broker on its way: it says so and
    /// tries again.
    /// </summary>
    private async Task RunOnceTheBrokerAcceptsAsync(
        WebApplication app, IServiceProvider services, PluginDiscovery pluginDiscovery, ClusterState clusterState, CancellationToken stopping)
    {
        var config = services.GetRequiredService<BrokerConfig>();
        var workerConfig = services.GetRequiredService<ConnectWorkerConfig>();
        var loggers = services.GetRequiredService<ILoggerFactory>();
        var ofSeveral = EmbeddedConnectInCluster.Applies(config);
        if (workerConfig.Sasl is null && config.Security is { SaslEnabled: true, AllowAnonymous: false })
        {
            StayOff(app.Logger, reason: null);
            return;
        }

        try
        {
            await services.GetRequiredService<ClientListenerSignal>().WaitUntilAcceptingAsync(stopping).ConfigureAwait(false);
            // The config topic says whose turn it is, so it is there first.
            await EnsureTopicsAsync(config, workerConfig, ofSeveral, app.Logger, stopping).ConfigureAwait(false);

            var seat = new ConnectSeat(
                () => LeaderOfTheConfigTopic(config, clusterState) is var leader && (leader == config.BrokerId || (leader is null && !ofSeveral)),
                () => clusterState.PartitionsChanged,
                async ct =>
                {
                    var run = await ConnectRun.StartAsync(config, workerConfig, pluginDiscovery, loggers, ct).ConfigureAwait(false);
                    _run = run;
                    return new Occupied(this, run);
                },
                RetryPause, StopTimeout, loggers.CreateLogger<ConnectSeat>());
            await seat.RunAsync(failedStartEnds: !ofSeveral, stopping).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // The broker stopped before it accepted a client, or while the worker started: nothing to run.
        }
        catch (Exception ex) when (workerConfig.Sasl is null && config.Security.AclEnabled)
        {
            // Nobody may do what the worker needs. The broker has more to do than that, and was secured on purpose.
            StayOff(app.Logger, ex);
        }
        catch (Exception ex)
        {
            app.Logger.LogCritical(ex, "The Connect worker did not start; stopping the broker");
            Environment.ExitCode = 1;
            // Not from here: the callbacks of the stop wait for this method.
            _ = Task.Run(app.Lifetime.StopApplication, CancellationToken.None);
        }
    }

    private void StayOff(ILogger logger, Exception? reason)
    {
        _withoutUser = true;
        logger.LogError(reason, "{Reason}", NeedsAUser);
    }

    private static async Task EnsureTopicsAsync(
        BrokerConfig config, ConnectWorkerConfig workerConfig, bool ofSeveral, ILogger logger, CancellationToken stopping)
    {
        while (true)
        {
            try
            {
                var client = await ConnectRun.ConnectAsync(config, stopping).ConfigureAwait(false);
                await using (client.ConfigureAwait(false))
                {
                    await ConnectInternalTopics.EnsureAsync(client, workerConfig, logger, stopping).ConfigureAwait(false);
                }
                return;
            }
            catch (Exception ex) when (ofSeveral && !stopping.IsCancellationRequested)
            {
                // Fewer brokers than replicas while the cluster starts, or no controller for a moment.
                logger.LogWarning("The topics of the Connect worker are not there yet, trying again in {Seconds} s: {Reason}",
                    RetryPause.TotalSeconds, ex.Message);
                await Task.Delay(RetryPause, stopping).ConfigureAwait(false);
            }
        }
    }

    private static int? LeaderOfTheConfigTopic(BrokerConfig config, ClusterState clusterState) =>
        clusterState.GetPartitionState(new TopicPartition { Topic = config.Connect.ConfigTopic, Partition = 0 }) is { LeaderBrokerId: >= 0 } state
            ? state.LeaderBrokerId
            : null;

    /// <summary>The broker to ask instead of this one; null when this one runs the worker, or is alone.</summary>
    private static ConnectForwarding.Target? WorkerElsewhere(BrokerConfig config, ClusterState clusterState, bool grpc)
    {
        var leader = LeaderOfTheConfigTopic(config, clusterState);
        if (leader == config.BrokerId || (leader is null && !EmbeddedConnectInCluster.Applies(config)))
            return null;
        return new ConnectForwarding.Target(leader,
            leader is { } id && clusterState.GetBroker(id) is { } broker ? PeerHttpEndpoints.Of(broker, grpc) : null);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        _peers?.Dispose();
        _stopping.Dispose();
        return ValueTask.CompletedTask;
    }

    private sealed class Occupied(SurgewaveConnectBrokerPlugin plugin, ConnectRun run) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            plugin._run = null;
            return run.DisposeAsync();
        }
    }
}
