using System.Collections.ObjectModel;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Observability;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Read;
using Kuestenlogik.Surgewave.Storage.Engine;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Runtime;

/// <summary>
/// A Surgewave broker runtime that can run embedded or standalone.
/// Use <see cref="CreateBuilder"/> for fluent configuration.
/// </summary>
/// <remarks>
/// It runs the broker of the broker application, from the same registrations (<see cref="SurgewaveBrokerServices"/>),
/// with the listeners and the storage the options name (#206).
/// </remarks>
/// <example>
/// <code>
/// // Testing with in-memory storage and auto-port
/// await using var surgewave = await SurgewaveRuntime.CreateBuilder()
///     .WithPort(0)
///     .WithStorageEngine(StorageEngines.Memory)
///     .Build()
///     .StartAsync();
///
/// // Production with persistent storage
/// await using var surgewave = await SurgewaveRuntime.CreateBuilder()
///     .WithPort(9092)
///     .WithDataDirectory("./data")
///     .Build()
///     .StartAsync();
/// </code>
/// </example>
public sealed class SurgewaveRuntime : IAsyncDisposable
{
    private readonly SurgewaveRuntimeOptions _options;
    private readonly string _dataDirectory;
    private readonly bool _ownsDataDirectory;
    private readonly ILoggerFactory _loggerFactory;

    // The broker's parts, owned by these services; the engine starts and stops them.
    private IServiceProvider? _services;
    private BrokerEngine? _engine;

    // What serves the broker over HTTP, where a package that can was asked for it; it owns the services then.
    private IBrokerHttpHost? _http;
    private KafkaConnectionHandler? _kafka;

    // Taken from the services at the start: a runtime that has stopped still says what it was, its services do not.
    private ConsumerGroupCoordinator? _groups;
    private ClusterIdManager? _clusterIdentity;
    private CancellationTokenSource? _cts;
    private Task? _brokerTask;

    // Completed when this broker can answer: until then its client listener is bound and accepts nobody (#318).
    private readonly TaskCompletionSource _clientsMayCome = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _actualPort;
    private int _actualReplicationPort;
    private bool _disposed;

    /// <summary>
    /// The actual port the broker is listening on.
    /// Useful when Port was set to 0 for automatic assignment.
    /// </summary>
    public int Port => _actualPort;

    /// <summary>
    /// The host address the broker is bound to.
    /// </summary>
    public string Host => _options.Host;

    /// <summary>
    /// Bootstrap servers string for Kafka clients (host:port).
    /// </summary>
    public string BootstrapServers => $"{Host}:{Port}";

    /// <summary>
    /// Where this broker serves its REST API and its health probes; null for a broker without one, which is the default.
    /// <c>WithHttpApi</c> of the package <c>Kuestenlogik.Surgewave.Hosting</c> asks for it.
    /// </summary>
    public Uri? RestAddress => _http?.RestAddress;

    /// <summary>
    /// Where this broker serves its gRPC API, for a <c>GrpcChannel</c>; null where <see cref="RestAddress"/> is.
    /// </summary>
    public Uri? GrpcAddress => _http?.GrpcAddress;

    /// <summary>
    /// The data directory where logs are stored.
    /// </summary>
    public string DataDirectory => _dataDirectory;

    /// <summary>
    /// The broker ID.
    /// </summary>
    public int BrokerId => _options.BrokerId;

    /// <summary>
    /// The underlying SurgewaveBroker instance.
    /// </summary>
    public SurgewaveBroker Broker => _engine?.Listener ?? throw new InvalidOperationException("Broker not started");

    /// <summary>
    /// The LogManager for direct log access.
    /// </summary>
    public LogManager LogManager => _engine?.LogManager ?? throw new InvalidOperationException("Broker not started");

    /// <summary>
    /// The groups on the classic protocol this broker coordinates, with their state and the number of their members.
    /// </summary>
    public IReadOnlyList<(string GroupId, string State, int MemberCount)> ConsumerGroups =>
        _groups?.GetGroupSummaries() ?? [];

    /// <summary>
    /// Completes at the next change of <see cref="ConsumerGroups"/> (#330). Take it before looking, then await it.
    /// </summary>
    public Task ConsumerGroupsChanged => _groups?.GroupsChanged ?? Task.Delay(Timeout.Infinite);

    /// <summary>
    /// Whether cluster mode is enabled.
    /// </summary>
    public bool IsClusterEnabled => _options.EnableCluster;

    /// <summary>
    /// The actual replication port (only valid when EnableCluster = true).
    /// </summary>
    public int ReplicationPort => _actualReplicationPort;

    /// <summary>
    /// The ClusterState (only valid when EnableCluster = true).
    /// </summary>
    public ClusterState? ClusterState => Cluster?.State;

    /// <summary>
    /// Whether this broker answers the Kafka API: a request for an API without a handler gets a frame without a body,
    /// which a Kafka client cannot read (#240).
    /// </summary>
    public bool HandlesKafkaApi(ApiKey apiKey) => _kafka?.HasHandler(apiKey) ?? false;

    /// <summary>
    /// This broker's cluster id (#203): configured, persisted, or adopted from its cluster's metadata log.
    /// </summary>
    public ClusterIdManager ClusterIdentity => _clusterIdentity ?? throw new InvalidOperationException("Broker not started");

    /// <summary>
    /// Whether this broker is currently the controller (only valid when EnableCluster = true).
    /// </summary>
    public bool IsController => Cluster?.Controller.IsController ?? false;

    /// <summary>
    /// Completes the next time <see cref="IsController"/> may have changed: this broker has followed a change of the
    /// metadata log's leadership (#243). Take it before looking, then await it. Never completes on a broker without
    /// a cluster.
    /// </summary>
    public Task ControllerChanged => Cluster?.Controller.OfficeChanged ?? Task.Delay(Timeout.Infinite);

    /// <summary>
    /// The startup handshake of a broker in a cluster (#250): completes when it has caught up with the metadata log —
    /// applied what the leader of the current term had committed, and taken up the partitions that gives it — and lets
    /// clients in; at once if it already does, and at once without a cluster, where there is no such log. Cancelled with
    /// <paramref name="cancellationToken"/>, and when the broker stops first.
    /// </summary>
    /// <remarks>
    /// <see cref="StartAsync"/> waits for it itself where the broker is its whole quorum. A broker of a larger quorum
    /// gets there only once a majority of the voters runs, which is after the host has started them; until then its
    /// port is bound and a client that connects waits (#318). <see cref="StartClusterAsync"/> waits for this, for the
    /// brokers it starts. A cluster component that cannot
    /// start fails <see cref="StartAsync"/>.
    /// </remarks>
    public async Task WaitForMetadataCaughtUpAsync(CancellationToken cancellationToken = default)
    {
        if (Cluster is null)
            return;

        await _engine!.ReadyForClientsAsync(cancellationToken).ConfigureAwait(false);
        await Broker.WaitUntilAcceptingAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Health of the peer brokers as seen by this broker's failure detector — the input to
    /// controller re-election and ISR shrinking. Empty until the first heartbeat is sent to a peer; never
    /// contains this broker itself, which is why it is not the place to ask whether the local
    /// broker is alive (<c>HeartbeatManager.IsBrokerAlive</c> answers that one directly).
    /// </summary>
    public IReadOnlyDictionary<int, BrokerHealthState> PeerHealth =>
        Cluster?.PeerHealth ?? ReadOnlyDictionary<int, BrokerHealthState>.Empty;

    /// <summary>
    /// Completes at the next change of <see cref="PeerHealth"/>: a peer watched for the first time, reported failed,
    /// or recovered. Take it before looking, then await it. Never completes on a broker without a cluster.
    /// </summary>
    public Task PeerHealthChanged => Cluster?.PeerHealthChanged ?? Task.Delay(Timeout.Infinite);

    /// <summary>
    /// How this broker stands to its cluster's metadata log, and with that whether it is to be sent clients (#263); null
    /// on a broker without a cluster.
    /// </summary>
    public MetadataStanding? MetadataStanding => Cluster?.Controller.MetadataStanding;

    /// <summary>
    /// Whether this broker is the Raft leader — that is, the active controller.
    /// </summary>
    public bool IsRaftLeader => Cluster?.MetadataLog.IsLeader ?? false;

    /// <summary>
    /// The RaftNode instance.
    /// </summary>
    public RaftNode? RaftNode => Cluster?.MetadataLog;

    private BrokerCluster? Cluster => _engine?.Cluster;

    private SurgewaveRuntime(SurgewaveRuntimeOptions options)
    {
        _options = options;
        _loggerFactory = options.LoggerFactory ?? NullLoggerFactory.Instance;

        if (options.DataDirectory != null)
        {
            _dataDirectory = options.DataDirectory;
            _ownsDataDirectory = false;
        }
        else
        {
            _dataDirectory = Path.Combine(Path.GetTempPath(), "surgewave-runtime", Guid.NewGuid().ToString("N"));
            _ownsDataDirectory = true;
        }
    }

    /// <summary>
    /// Create a builder for fluent configuration.
    /// </summary>
    public static SurgewaveRuntimeBuilder CreateBuilder() => new();

    /// <summary>
    /// Start a Surgewave broker with the specified options.
    /// </summary>
    public static async Task<SurgewaveRuntime> StartAsync(
        SurgewaveRuntimeOptions options,
        CancellationToken cancellationToken = default)
    {
        var instance = new SurgewaveRuntime(options);
        try
        {
            await instance.StartInternalAsync(cancellationToken);
        }
        catch
        {
            // A start that failed leaves nothing behind: the caller gets no instance it could dispose.
            await instance.DisposeAsync();
            throw;
        }
        return instance;
    }

    /// <summary>
    /// Starts the brokers of one cluster together and returns them ready: each has caught up with the metadata log
    /// and is registered with the controller (#264).
    /// </summary>
    /// <remarks>
    /// A broker of a quorum of several cannot be handed back ready by <see cref="StartAsync"/>: it gets there only
    /// once a majority of the voters runs, and whoever started the brokers one after the other had to find out for
    /// itself when the cluster could be used — by waiting, or by looking at it again and again. Here the brokers
    /// are started one after the other, none waited for, and then all of them are: as the shipped host waits before
    /// it reports ready. The options name the brokers as for <see cref="StartAsync"/>, each with the ports the
    /// others know it by. If one of them does not start, or a cluster component of one fails, those that did start
    /// are stopped and the failure is the caller's.
    /// </remarks>
    public static async Task<IReadOnlyList<SurgewaveRuntime>> StartClusterAsync(
        IReadOnlyList<SurgewaveRuntimeOptions> brokers,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(brokers);

        var instances = new List<SurgewaveRuntime>(brokers.Count);
        try
        {
            foreach (var options in brokers)
            {
                var instance = new SurgewaveRuntime(options);
                instances.Add(instance);
                await instance.StartInternalAsync(cancellationToken).ConfigureAwait(false);
            }

            await Task.WhenAll(instances.Select(i => i.WaitForMetadataCaughtUpAsync(cancellationToken))).ConfigureAwait(false);
        }
        catch
        {
            foreach (var instance in instances)
                await instance.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return instances;
    }

    private async Task StartInternalAsync(CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(_dataDirectory);

        // Find available ports if using automatic assignment
        // Both dynamic ports in one reservation: picked one after the other, the OS could hand the same
        // ephemeral port out twice and the broker failed validation with Port == ReplicationPort.
        var dynamicPorts = FindAvailablePorts(
            (_options.Port == 0 ? 1 : 0) + (_options.ReplicationPort == 0 ? 1 : 0), _options.EnableDualMode);
        var nextDynamic = 0;
        _actualPort = _options.Port == 0 ? dynamicPorts[nextDynamic++] : _options.Port;
        _actualReplicationPort = _options.ReplicationPort == 0 ? dynamicPorts[nextDynamic++] : _options.ReplicationPort;

        var config = CreateBrokerConfig();
        var configuration = BrokerConfiguration();
        var services = AddServices(config, configuration);
        _http = _options.HttpHost?.Invoke(services, config, configuration, _loggerFactory);
        _services = _http?.Services ?? services.BuildServiceProvider();

        // #170 — an invalid configuration stops the runtime here rather than surfacing later as a cluster that will not
        // form. Both configs together, so a caller fixing one sees all of it.
        if (_options.EnableCluster)
            ConfigValidator.ThrowIfAnyInvalid(config, _services.GetRequiredService<ClusteringConfig>());

        // A broker without a cluster is its own and has its id at once; in a cluster the first controller writes one to
        // the metadata log and every broker adopts it (#203).
        _clusterIdentity = _services.GetRequiredService<ClusterIdManager>();
        if (!_options.EnableCluster)
            _clusterIdentity.EnsureClusterId();

        _engine = _services.GetRequiredService<BrokerEngine>();
        _groups = _services.GetRequiredService<ConsumerGroupCoordinator>();
        _kafka = _services.GetServices<IConnectionHandler>().OfType<KafkaConnectionHandler>().FirstOrDefault();
        await _engine.PrepareAsync(cancellationToken);

        _cts = new CancellationTokenSource();
        var stopping = _cts.Token;
        _brokerTask = Task.Run(() => _engine.Listener.StartAsync(_clientsMayCome.Task, stopping), cancellationToken);

        // Wait until the listener is bound; a bind that failed is reported here. Nobody is let in yet (#318): a client
        // that comes now waits in the listen backlog, as with the shipped host, until this broker can answer it.
        await _engine.Listener.WaitUntilListeningAsync(cancellationToken);

        // A metadata log that cannot be read and a replication port that cannot be bound stop the start.
        await _engine.StartAsync(stopping);
        _ = LetClientsInOnceReadyAsync(stopping);

        // Its health probes answer from here on, and everything else once the metadata log is applied, as with the
        // broker application.
        if (_http is not null)
            await _http.StartAsync(cancellationToken);

        // The startup handshake (#250), where this broker can complete it on its own: a broker that is its whole quorum
        // elects itself and applies its own log, so it is returned to the caller caught up — a topic created before a
        // restart is there for the first request. A broker of a larger quorum, and an observer, catch up only once a
        // majority runs and knows them, and an embedding host starts its brokers one after the other: it gets a broker
        // whose port is bound and that lets clients in once it has caught up, and can wait for that on
        // WaitForMetadataCaughtUpAsync.
        if (Cluster is null)
            await _engine.Listener.WaitUntilAcceptingAsync(cancellationToken);
        else if (Cluster.MetadataLog.CatchesUpAlone)
            await WaitForMetadataCaughtUpAsync(cancellationToken);
    }

    // The rest of the startup handshake (#318): the connections to the client listener are accepted once this broker can
    // answer them, in a cluster once it has caught up with the metadata log.
    private async Task LetClientsInOnceReadyAsync(CancellationToken stopping)
    {
        try
        {
            await _engine!.ReadyForClientsAsync(stopping).ConfigureAwait(false);
            _clientsMayCome.TrySetResult();
        }
        catch (OperationCanceledException)
        {
            _clientsMayCome.TrySetCanceled(CancellationToken.None);
        }
        catch (Exception ex)
        {
            _clientsMayCome.TrySetException(ex);
        }
    }

    /// <summary>The broker's configuration: the host's section, where it named one, and over it what the options say.</summary>
    private BrokerConfig CreateBrokerConfig()
    {
        var config = _options.Configuration is { } section ? BrokerConfigLists.Read(section) : new BrokerConfig();

        config.Host = _options.Host;
        config.Port = _actualPort;
        config.EnableDualMode = _options.EnableDualMode;
        config.BrokerId = _options.BrokerId;
        config.Rack = _options.Rack;
        config.MessageMaxBytes = _options.MessageMaxBytes;
        config.GroupInitialRebalanceDelayMs = (int)_options.InitialRebalanceDelay.TotalMilliseconds;
        config.DataDirectory = _dataDirectory;
        // The broker's own files stay with its data: the application's default is a directory beside the process.
        config.LogDirectory = _options.Configuration?[nameof(BrokerConfig.LogDirectory)] ?? Path.Combine(_dataDirectory, "logs");
        config.StorageEngine = _options.StorageEngine;
        config.LogRetentionHours = _options.RetentionHours;
        config.LogRetentionBytes = _options.RetentionBytes;
        config.AutoCreateTopics = _options.AutoCreateTopics;
        config.DefaultNumPartitions = _options.DefaultNumPartitions;
        config.DefaultReplicationFactor = _options.DefaultReplicationFactor;
        config.ShutdownTimeoutSeconds = _options.ShutdownTimeoutSeconds;
        config.Kafka.Enabled = _options.EnableKafka;

        config.ReplicationPort = _actualReplicationPort;
        config.ReplicationBindAddress ??= LoopbackReplicationBindAddress(_options);
        config.ClusterNodes = BuildClusterNodesString();
        config.ProcessRoles = _options.ProcessRoles;
        config.ControllerQuorumVoters = _options.ControllerQuorumVoters;
        config.ClusterId = _options.ClusterId;
        config.OffsetsTopicNumPartitions = _options.OffsetsTopicNumPartitions ?? config.OffsetsTopicNumPartitions;
        config.TransactionStateLogNumPartitions = _options.TransactionStateLogNumPartitions ?? config.TransactionStateLogNumPartitions;
        config.ShareStateTopicNumPartitions = _options.ShareStateTopicNumPartitions ?? config.ShareStateTopicNumPartitions;
        config.HeartbeatIntervalMs = _options.HeartbeatIntervalMs;
        config.HeartbeatTimeoutMs = _options.HeartbeatTimeoutMs;
        config.RaftDataDirectory ??= Path.Combine(_dataDirectory, "raft");
        config.RaftElectionTimeoutMinMs = _options.RaftElectionTimeoutMinMs;
        config.RaftElectionTimeoutMaxMs = _options.RaftElectionTimeoutMaxMs;
        config.RaftHeartbeatIntervalMs = _options.RaftHeartbeatIntervalMs;
        config.RaftPeerDiscoveryTimeoutSeconds = _options.RaftPeerDiscoveryTimeoutSeconds;
        config.RaftSnapshotEntries = _options.RaftSnapshotEntries;
        config.RaftSnapshotRetainedEntries = _options.RaftSnapshotRetainedEntries;

        config.Security.SaslEnabled = _options.EnableSasl;
        config.Security.TlsEnabled = _options.EnableTls;
        config.Security.AclEnabled = _options.EnableAcl;
        return config;
    }

    /// <summary>
    /// The services of this broker, its own and not the host's: what differs from the broker application is registered
    /// here, the broker itself by <see cref="SurgewaveBrokerServices.AddSurgewaveBroker"/>.
    /// </summary>
    private ServiceCollection AddServices(BrokerConfig config, IConfigurationRoot configuration)
    {
        var services = new ServiceCollection();
        services.AddSingleton(_loggerFactory);
        services.AddSingleton(typeof(ILogger<>), typeof(Logger<>));
        services.AddSingleton(config);
        services.AddSingleton(sp => CreateSegmentFactory(sp.GetServices<IStorageEnginePlugin>(), configuration));

        var queueViews = new QueueViewConfig();
        configuration.GetSection(QueueViewConfig.SectionName).Bind(queueViews);
        services.AddSingleton(queueViews);
        // Publishing the pipeline's events costs on every request, so it is there only for a host that asks for it.
        if (configuration.GetValue($"{SurgewaveObservabilityOptions.ConfigSection}:Enabled", defaultValue: false))
            services.AddSurgewaveBrokerObservability(configuration);

        if (_options.PartitionAppender is { } appender)
            services.AddSingleton(appender);
        if (_options.DisaggregatedReader is { } reader)
            services.AddSingleton<IDisaggregatedSegmentReader>(reader);

        // The transport between brokers: TCP. QUIC needs a certificate and msquic, and is the broker application's.
        // Registered explicitly: the module initializer has not run while nothing here names a type of that assembly.
        TcpTransportRegistration.Register();
        services.AddSingleton<IPeerTransport>(sp =>
            PeerTransportFactory.Create(sp.GetRequiredService<ClusteringConfig>().InterBrokerTransport));

        if (_options.EnableKafka)
            SurgewaveKafkaProtocolPlugin.AddKafkaProtocol(services, configuration, _options.EnableCluster);

        services.AddSurgewaveBroker(config, new BrokerComposition { Clustered = _options.EnableCluster });
        return services;
    }

    /// <summary>
    /// The configuration as the broker's parts read it, in the section <c>Surgewave</c> whatever the host calls its own,
    /// with what the options decide in it.
    /// </summary>
    private IConfigurationRoot BrokerConfiguration()
    {
        var settings = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in _options.Configuration?.AsEnumerable(makePathsRelative: true) ?? [])
            settings[$"{BrokerConfig.SectionName}:{key}"] = value;
        settings[$"{BrokerConfig.SectionName}:Security:SaslEnabled"] = _options.EnableSasl.ToString();
        return new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
    }

    // The engines this package brings, and those of the plugins the host installed. A name none of them has stops the start,
    // as it does the broker application's: it used to write files where another engine was asked for.
    private ILogSegmentFactory CreateSegmentFactory(IEnumerable<IStorageEnginePlugin> installed, IConfiguration configuration)
    {
        if (_options.CustomLogSegmentFactory is { } custom)
            return custom();

        IStorageEnginePlugin[] engines = [new FileStoragePlugin(), new MemoryStoragePlugin(), new ZeroCopyMemoryStoragePlugin(), .. installed];
        var engine = engines.FirstOrDefault(e => e.SupportedModes.Contains(_options.StorageEngine, StringComparer.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException(
                $"There is no storage engine '{_options.StorageEngine}'. Available: {string.Join(", ", engines.SelectMany(e => e.SupportedModes))}. "
                + "Give the broker a log segment factory of its own, or install the plugin of the engine and name its directory in WithHttpApi.");
        return engine.CreateFactory(_options.StorageEngine, configuration);
    }

    private string BuildClusterNodesString()
    {
        if (!_options.EnableCluster || _options.ClusterNodes.Count == 0)
        {
            return string.Empty;
        }

        // Include this broker and all configured nodes
        var thisNode = $"{_options.BrokerId}:{_options.Host}:{_actualPort}:{_actualReplicationPort}";
        var id = _options.BrokerId.ToString(CultureInfo.InvariantCulture);
        var others = _options.ClusterNodes.Where(n => n.Split(':', 2)[0].Trim() != id);

        return string.Join(",", others.Prepend(thisNode).Distinct());
    }

    /// <summary>
    /// The address the replication listener binds where the client listener binds loopback: the same loopback
    /// address, so an embedded broker that only its own host reaches listens on nothing else. Null, and with it
    /// every interface, where the client listener is reachable from outside the host — a host that is not a
    /// loopback address, or dual mode — since the other brokers of such a cluster may be on other hosts.
    /// </summary>
    private static string? LoopbackReplicationBindAddress(SurgewaveRuntimeOptions options)
    {
        if (options.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            return options.EnableDualMode ? null : IPAddress.Loopback.ToString();
        return IPAddress.TryParse(options.Host, out var address) && IPAddress.IsLoopback(address)
            ? address.ToString()
            : null;
    }

    /// <summary>
    /// Free ports, distinct from each other: every listener stays bound until all are picked, so the OS cannot
    /// return one port twice.
    /// </summary>
    private static int[] FindAvailablePorts(int count, bool enableDualMode)
    {
        var bindAddress = enableDualMode ? IPAddress.IPv6Any : IPAddress.Loopback;
        var listeners = new List<TcpListener>(count);
        try
        {
            for (var i = 0; i < count; i++)
            {
                var listener = new TcpListener(bindAddress, 0);
                if (enableDualMode)
                {
                    listener.Server.DualMode = true;
                }
                listener.Start();
                listeners.Add(listener);
            }

            return [.. listeners.Select(l => ((IPEndPoint)l.LocalEndpoint).Port)];
        }
        finally
        {
            foreach (var listener in listeners)
            {
                listener.Stop();
            }
        }
    }

    /// <summary>
    /// Initiates a graceful shutdown, transferring leadership and notifying the cluster.
    /// </summary>
    /// <param name="timeout">Maximum time to wait for graceful shutdown</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>True if shutdown was graceful</returns>
    public async Task<bool> GracefulShutdownAsync(TimeSpan timeout, CancellationToken ct = default)
    {
        if (Cluster is { } cluster)
        {
            return await cluster.Controller.GracefulShutdownAsync(timeout, ct);
        }

        // Not in cluster mode - graceful shutdown is trivial
        return true;
    }

    /// <summary>
    /// Awaits a background task during shutdown, reporting a fault instead of
    /// propagating it. Cancellation is the normal path and says nothing.
    /// </summary>
    private async Task ObserveBackgroundTaskAsync(Task? task, string name)
    {
        if (task is null)
            return;

        try
        {
            await task;
        }
        catch (OperationCanceledException)
        {
            // Expected: shutdown cancelled it.
        }
        catch (Exception ex)
        {
            _loggerFactory.CreateLogger<SurgewaveRuntime>().LogWarning(
                ex, "The {Task} task had faulted before shutdown observed it", name);
        }
    }

    /// <summary>
    /// Stop the broker and clean up resources.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        // The API is a client of everything below and goes first.
        if (_http is not null)
            await _http.StopAsync();

        // Phase 1: Graceful shutdown (if in cluster mode)
        if (Cluster is not null)
        {
            try
            {
                var gracefulTimeout = TimeSpan.FromSeconds(_options.ShutdownTimeoutSeconds / 2);
                await GracefulShutdownAsync(gracefulTimeout);
            }
            catch (Exception)
            {
                // Graceful shutdown failed, proceed with hard shutdown
            }
        }

        // Phase 2: Signal cancellation for remaining tasks
        if (_cts != null)
        {
            await _cts.CancelAsync();
            _cts.Dispose();
        }

        // The listener's task. A fault in it is observed and logged here, never rethrown: Dispose reporting a failure that
        // happened minutes earlier, somewhere else, is how a startup problem turns into a confusing teardown error (#151).
        await ObserveBackgroundTaskAsync(_brokerTask, "broker");

        // Each part after those that use it, and then the services, which find everything stopped.
        if (_engine is not null)
            await _engine.StopAsync();
        if (_http is not null)
            await _http.DisposeAsync();
        else if (_services is IAsyncDisposable services)
            await services.DisposeAsync();

        // Clean up data directory if we created it and cleanup is enabled
        if (_ownsDataDirectory && _options.CleanupOnDispose)
        {
            try
            {
                if (Directory.Exists(_dataDirectory))
                {
                    Directory.Delete(_dataDirectory, recursive: true);
                }
            }
            catch
            {
                // Ignore cleanup errors
            }
        }
    }
}
