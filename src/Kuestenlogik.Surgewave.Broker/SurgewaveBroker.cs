using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;
using Kuestenlogik.Surgewave.Broker.KeyValue;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Broker.StreamsGroups;
using Kuestenlogik.Surgewave.Connect;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Repository;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Schema.Registry;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Kuestenlogik.Surgewave.Plugins.Packaging;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Surgewave broker server — a protocol-neutral TCP listener. On each accepted connection it
/// peeks the first magic bytes and hands the socket to the first registered
/// <see cref="IConnectionHandler"/> that claims it (native first, plugin-provided protocols like
/// Kafka as fallbacks). The broker itself carries no wire-protocol code: the Kafka wire loop
/// moved into the Kafka plugin as a registered <see cref="IConnectionHandler"/> (#59 b5).
/// </summary>
public sealed class SurgewaveBroker : IAsyncDisposable, ISurgewaveStreamHandler
{
    private readonly BrokerConfig _config;
    private readonly LogManager _logManager;
    private readonly ILogger<SurgewaveBroker> _logger;
    // The broker's own client listener, and the further ones by name (#273).
    private readonly (TcpListener Socket, string? Name)[] _listeners;
    private readonly CancellationTokenSource _shutdownCts = new();

    // Cancelled first when the broker stops: its connections take no further request and end once what they have
    // read is answered. _shutdownCts follows when the shutdown timeout has run out, for those that did not.
    private readonly CancellationTokenSource _drainCts = new();

    // Completed when the listener is bound and its connections are accepted, failed with what kept it from binding.
    private readonly TaskCompletionSource _accepting = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _listening = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<Task> _clientTasks = [];

    // The sockets of the connections being served, so that a stop that has run out of time can close them: a
    // handler that waits in a read or a write ends with its socket, whatever it does with its token.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<TcpClient, byte> _clients = new();
    private bool _disposed;

    // Frozen at construction: the ordered per-connection protocol handlers, walked once per
    // CONNECTION in HandleAsync (native first, then plugin-provided fallbacks like Kafka) — never
    // per request. Replaces the hardwired native-vs-Kafka branch so Kafka lives in a plugin (#59).
    private readonly IConnectionHandler[] _connectionHandlers;

    // Metrics
    private readonly BrokerMetrics _metrics;

    // TLS handler
    private readonly TlsHandler? _tlsHandler;

    // Surgewave native protocol handler
    private readonly SurgewaveNativeHandler _nativeHandler;

    /// <summary>
    /// Passes the leadership view to the native data path once clustering exists (#164).
    /// </summary>
    public void SetPartitionLeadership(Abstractions.Routing.IPartitionLeadership? leadership)
        => _nativeHandler.SetPartitionLeadership(leadership);

    /// <summary>
    /// Passes what knows which records the in-sync replicas have to the native data path (#282). A broker that runs
    /// alone never calls this.
    /// </summary>
    public void SetCommitGate(Kuestenlogik.Surgewave.Core.Replication.IPartitionCommitGate? commitGate)
        => _nativeHandler.SetCommitGate(commitGate);

    /// <summary>
    /// Passes the view of the cluster to the native handlers that describe it (#272). A broker that runs alone never
    /// calls this, and describes itself.
    /// </summary>
    public void SetClusterView(Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView? cluster)
        => _nativeHandler.SetClusterView(cluster);

    /// <summary>
    /// Hands an election asked for over the native protocol to the cluster (#297). A broker without a cluster never
    /// calls this: it leads every partition it has, and no election is needed.
    /// </summary>
    public void SetLeaderElector(Kuestenlogik.Surgewave.Clustering.Replication.IClusterLeaderElector? elector)
        => _nativeHandler.SetLeaderElector(elector);

    /// <summary>Passes the settings that change at runtime to the native protocol's AlterBrokerConfig (#70).</summary>
    public void SetDynamicConfig(IDynamicBrokerConfig? dynamicConfig)
        => _nativeHandler.SetDynamicConfig(dynamicConfig);
    private readonly ILoggerFactory _nativeLoggerFactory;
    private readonly ConnectorRepositoryManager _connectorRepositoryManager;

    /// <summary>
    /// Connector-repository manager backing the Native <c>SearchPlugins</c>
    /// operation. Exposed so Program.cs can call
    /// <see cref="ConnectorRepositoryManager.SyncFromStore"/> with the
    /// broker's <c>RepositoryStore</c> singleton at startup — without that
    /// hop the manager would keep its hard-coded NuGet.org default and
    /// silently ignore everything the operator edits in
    /// <c>/plugins/sources</c>.
    /// </summary>
    public ConnectorRepositoryManager ConnectorRepositoryManager => _connectorRepositoryManager;

    // Enterprise plugin: Kuestenlogik.Surgewave.Transport.SharedMemory
    // private readonly SharedMemoryNativeHandler? _sharedMemoryHandler;

    /// <summary>Creates the Surgewave broker.</summary>
    public SurgewaveBroker(
        BrokerConfig config,
        LogManager logManager,
        RecordBatchSerializer serializer,
        NativeGroupCoordinator nativeGroupCoordinator,
        TransactionCoordinator transactionCoordinator,
        QuotaManager quotaManager,
        BrokerMetrics metrics,
        ILogger<SurgewaveBroker> logger,
        IEnumerable<IConnectionHandler>? connectionHandlers = null,
        SchemaStore? schemaStore = null,
        CompatibilityChecker? compatibilityChecker = null,
        ConnectWorker? connectWorker = null,
        PluginDiscovery? pluginDiscovery = null,
        DlqManager? dlqManager = null,
        Transactions.CrossTopicTransactionManager? crossTopicTxnManager = null,
        KvBucketManager? kvBucketManager = null,
        Kuestenlogik.Surgewave.Core.Monitoring.ILagCalculator? lagCalculator = null,
        ILoggerFactory? loggerFactory = null,
        AclAuthorizer? aclAuthorizer = null,
        ISaslSignIn? signIn = null)
    {
        _config = config;
        _logManager = logManager;
        _metrics = metrics;
        _logger = logger;

        // Register state accessors for observable gauges
        _metrics.RegisterStateAccessors(
            () => _logManager.ListTopics().Count(),
            () => _logManager.ListTopics().Sum(t =>
            {
                long totalSize = 0;
                for (int i = 0; i < t.PartitionCount; i++)
                {
                    var log = _logManager.GetLog(new Core.Models.TopicPartition { Topic = t.Name, Partition = i });
                    if (log != null) totalSize += log.TotalSize;
                }
                return totalSize;
            }));

        // On BindAddress where one is set, Host then being only what clients are told; otherwise on Host.
        var address = ListenerAddress.Resolve(_config.BindAddress, _config.Host, _config.EnableDualMode);
        _listeners =
        [
            (Bind(address, _config.Port), null),
            .. _config.Listeners.Select(l =>
                (Bind(string.IsNullOrEmpty(l.BindAddress) ? address : IPAddress.Parse(l.BindAddress), l.Port), (string?)l.Name)),
        ];
        _config.AdvertiseLoopbackByAddress();

        // Initialize TLS handler if enabled
        if (_config.Security.TlsEnabled)
        {
            _tlsHandler = new TlsHandler(_config.Security);
        }

        // Initialize Surgewave native protocol handler.
        //
        // The host's factory, not one built here. A library that news up its own
        // LoggerFactory.Create(b => b.AddConsole()) writes past every decision the host made:
        // the levels in its appsettings.json do not reach this subtree, an operator who
        // configured a file or OTel sink loses these lines, and gets console output nobody
        // asked for. A host that passes nothing gets silence rather than a surprise sink.
        _nativeLoggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        // Connector repository manager for the SearchPlugins/InstallPlugin native ops.
        // Uses the configured PluginsDirectory (the same one the Connect plugin
        // scans), so that Control's plugin marketplace lists the installed
        // connectors as "installed".
        // Most specific scope, matching what the Connect plugin scans, so Control's
        // marketplace lists the same connectors the broker actually loaded.
        var pluginsDirAbsolute = SurgewaveConnectorDirectories
            .SearchOrder(_config.Connect.PluginsDirectory)[^1];
        _connectorRepositoryManager = new ConnectorRepositoryManager(pluginsDirAbsolute);
        _nativeHandler = new SurgewaveNativeHandler(
            _logManager,
            serializer,
            nativeGroupCoordinator,
            _config,
            _nativeLoggerFactory,
            transactionCoordinator: transactionCoordinator,
            quotaManager: quotaManager,
            schemaStore: schemaStore,
            compatibilityChecker: compatibilityChecker,
            connectWorker: connectWorker,
            pluginDiscovery: pluginDiscovery,
            dlqManager: dlqManager,
            crossTopicTxnManager: crossTopicTxnManager,
            kvBucketManager: kvBucketManager,
            repositoryManager: _connectorRepositoryManager,
            lagCalculator: lagCalculator,
            aclAuthorizer: aclAuthorizer,
            signIn: signIn);

        // The broker owns only the NATIVE protocol handler; every other protocol (Kafka today)
        // plugs in as a registered IConnectionHandler contributed via DI (#59 b5). The set is
        // frozen + order-sorted at ctor and walked once per CONNECTION — never per request. When
        // no Kafka handler is contributed (Surgewave:Kafka:Enabled=false, #58) the broker serves
        // native-only and closes any non-native peer.
        var handlers = new List<IConnectionHandler> { new NativeConnectionHandler(_nativeHandler) };
        if (connectionHandlers is not null)
            handlers.AddRange(connectionHandlers);
        _connectionHandlers = [.. handlers.OrderBy(h => h.Order)];

        // Enterprise plugin: Kuestenlogik.Surgewave.Transport.SharedMemory
        // Shared memory handler requires the Kuestenlogik.Surgewave.Transport.SharedMemory package.
    }

    /// <summary>
    /// Completes when the listener is bound and the broker accepts the connections made to it: what a host waits on
    /// before it reports the broker ready. Fails with what kept the listener from binding; cancelled with
    /// <paramref name="cancellationToken"/>, and when the broker stops before it accepted a connection.
    /// </summary>
    public Task WaitUntilAcceptingAsync(CancellationToken cancellationToken = default) =>
        _accepting.Task.WaitAsync(cancellationToken);

    /// <summary>
    /// Completes when the listener is bound, whether connections are accepted yet or not (#318): its port is this
    /// broker's, and a client that connects waits. Fails with what kept the listener from binding.
    /// </summary>
    public Task WaitUntilListeningAsync(CancellationToken cancellationToken = default) =>
        _listening.Task.WaitAsync(cancellationToken);

    /// <summary>Binds the listener and accepts connections until the broker stops.</summary>
    public Task StartAsync(CancellationToken cancellationToken = default) =>
        StartAsync(Task.CompletedTask, cancellationToken);

    /// <summary>
    /// Binds the listener at once and accepts connections from the moment <paramref name="acceptFrom"/> completes,
    /// until the broker stops. If it is cancelled or fails, no connection is ever accepted.
    /// </summary>
    /// <remarks>
    /// For a host whose broker cannot answer yet — it has not caught up with its metadata log (#250). The port is
    /// bound first, as a Kafka broker binds its listeners before it processes requests: a port that is taken stops
    /// the start, and a client that connects meanwhile waits in the listen backlog and is answered once the broker
    /// can, instead of being answered from a state the broker has not caught up to.
    /// </remarks>
    public async Task StartAsync(Task acceptFrom, CancellationToken cancellationToken = default)
    {
        Log.BrokerStarting(_logger, _config.Host, _config.Port);
        Log.DataDirectory(_logger, _config.DataDirectory);

        // Enterprise plugin: Kuestenlogik.Surgewave.Transport.SharedMemory

        try
        {
            // Buffer policy on the listener BEFORE Start: accepted sockets inherit these on
            // Windows, and the listen-time receive buffer feeds the TCP window scale negotiated
            // in the SYN/ACK (later dynamic-config increases only apply within that scale).
            // Linux does not inherit listener options — the per-accept set in HandleClientAsync
            // covers it there.
            foreach (var (socket, name) in _listeners)
            {
                socket.Server.SendBufferSize = _config.SocketSendBufferBytes;
                socket.Server.ReceiveBufferSize = _config.SocketReceiveBufferBytes;
                socket.Start();
                if (name is not null)
                {
                    var (host, port) = _config.EndpointFor(name);
                    Log.FurtherListenerStarted(_logger, name, socket.LocalEndpoint, host, port);
                }
            }
        }
        catch (Exception ex)
        {
            // All of them or none: a client of a listener that is up would find a broker that is not.
            foreach (var (socket, _) in _listeners)
                socket.Stop();
            _listening.TrySetException(ex);
            _accepting.TrySetException(ex);
            throw;
        }

        _listening.TrySetResult();
        Log.BrokerStarted(_logger);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdownCts.Token);

        try
        {
            await acceptFrom.WaitAsync(linkedCts.Token);
        }
        catch (OperationCanceledException)
        {
            // The broker stops, or what it waited for was given up: nobody is let in.
            _accepting.TrySetCanceled();
            return;
        }
        catch (Exception ex)
        {
            _accepting.TrySetException(ex);
            throw;
        }

        _accepting.TrySetResult();

        await Task.WhenAll(_listeners.Select(l => AcceptClientsAsync(l.Socket, l.Name, linkedCts.Token)));
    }

    private TcpListener Bind(IPAddress address, int port)
    {
        var listener = ListenerAddress.Listener(address.ToString(), port);
        if (listener.Server.AddressFamily == AddressFamily.InterNetworkV6 && address.Equals(IPAddress.IPv6Any))
            listener.Server.DualMode = _config.EnableDualMode;
        return listener;
    }

    private async Task AcceptClientsAsync(TcpListener socket, string? listener, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var client = await socket.AcceptTcpClientAsync(cancellationToken);
                var clientTask = HandleClientAsync(client, listener, _shutdownCts.Token);
                lock (_clientTasks)
                {
                    _clientTasks.Add(clientTask);
                    _clientTasks.RemoveAll(t => t.IsCompleted);
                }
            }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { break; } // Listener was stopped
            catch (ObjectDisposedException) { break; } // Listener was disposed
            catch (Exception ex) { Log.ErrorAcceptingClient(_logger, ex); }
        }
    }

    private async Task HandleClientAsync(TcpClient client, string? listener, CancellationToken cancellationToken)
    {
        using var _ = client;
        _clients.TryAdd(client, 0);
        var endpoint = client.Client.RemoteEndPoint;
        Log.ClientConnected(_logger, endpoint);

        _metrics.RecordConnectionOpened();
        _metrics.IncrementActiveConnections();

        var clientHost = endpoint is IPEndPoint ipEndpoint ? ipEndpoint.Address.ToString() : "*";

        try
        {
            // Must run here, not in the accept loop: a SocketException on an already-dead
            // client would hit the accept loop's catch (SocketException) and stop the listener.
            ConfigureAcceptedSocket(client, _config);
#pragma warning disable CA2000
            Stream stream;
            if (_tlsHandler != null)
            {
                try
                {
                    Log.TlsHandshakeStarting(_logger, endpoint);
                    stream = await _tlsHandler.AuthenticateAsServerAsync(client.GetStream(), cancellationToken);
#pragma warning restore CA2000
                    Log.TlsHandshakeCompleted(_logger, endpoint);
                }
                catch (Exception ex)
                {
                    Log.TlsHandshakeFailed(_logger, ex, endpoint);
                    _metrics.RecordError("tls_handshake_failed");
                    return;
                }
            }
            else
            {
                stream = client.GetStream();
            }

            await using var _stream = stream;
            await HandleAsync(stream, clientHost, endpoint, listener, cancellationToken);
        }
        catch (Exception) when (_drainCts.IsCancellationRequested)
        {
            // The broker stops and ended this connection, by its token or by its socket: no error of the client's
            // and none of the broker's. It was logged as one for every connection that stood (#304).
        }
        catch (Exception ex)
        {
            Log.ClientError(_logger, ex, endpoint);
            _metrics.RecordError("client_error");
        }
        finally
        {
            _clients.TryRemove(client, out byte _);
            _metrics.DecrementActiveConnections();
            Log.ClientDisconnected(_logger, endpoint);
        }
    }

    /// <summary>
    /// Per-accepted-socket policy: Nagle off — matches every outbound socket in the repo
    /// (TcpTransport, TcpPeerTransport, RemoteQueryClient) and makes the Kafka handler's
    /// "no FlushAsync, TCP_NODELAY pushes data immediately" assumption actually true — plus
    /// the configured socket buffers (<see cref="BrokerConfig.SocketSendBufferBytes"/>/
    /// <see cref="BrokerConfig.SocketReceiveBufferBytes"/>). Reads the config per accept, so
    /// dynamic changes apply to new connections (Kafka semantics). Runs once per connection.
    /// </summary>
    internal static void ConfigureAcceptedSocket(TcpClient client, BrokerConfig config)
    {
        client.NoDelay = true;
        client.SendBufferSize = config.SocketSendBufferBytes;
        client.ReceiveBufferSize = config.SocketReceiveBufferBytes;
    }

    /// <summary>
    /// Transport-neutral entry point: peeks the first four bytes on <paramref name="stream"/> and
    /// hands the connection to the first registered <see cref="IConnectionHandler"/> that claims
    /// the peeked magic (native first, then plugin-provided fallbacks like Kafka). Used both by the
    /// broker's own TCP accept loop and by alternative transports (QUIC, shared memory) that plug
    /// in via <see cref="SurgewaveStreamHandlerHolder"/>.
    /// </summary>
    public Task HandleAsync(
        Stream stream,
        string clientHost,
        EndPoint? endpoint,
        CancellationToken cancellationToken)
        => HandleAsync(stream, clientHost, endpoint, listener: null, cancellationToken);

    private async Task HandleAsync(
        Stream stream,
        string clientHost,
        EndPoint? endpoint,
        string? listener,
        CancellationToken cancellationToken)
    {
        // Read exactly 4 bytes for the magic-byte probe. Short reads happen on slow
        // links (and especially on QUIC where each datagram may deliver 1–2 bytes
        // depending on pacing), so loop until we've got all four.
        var magicBuffer = new byte[4];
        var totalRead = 0;

        // A connection that has not said what it speaks has nothing under way, and ends when the broker stops
        // (#256): a port probe or a client that connected and sent nothing held the stop as an idle client did.
        using (var unidentified = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _drainCts.Token))
        {
            try
            {
                while (totalRead < 4)
                {
                    var n = await stream.ReadAsync(magicBuffer.AsMemory(totalRead, 4 - totalRead), unidentified.Token);
                    if (n == 0)
                    {
                        Log.EndOfStream(_logger, endpoint);
                        return;
                    }
                    totalRead += n;
                }
            }
            catch (OperationCanceledException) when (_drainCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                return;
            }
        }

        // Hand the connection to the first registered protocol handler that claims the peeked
        // magic bytes. The registry is frozen at construction and walked once per CONNECTION —
        // never per request (#59). Native registers at Order 0; Kafka (when enabled) is the
        // catch-all fallback. In native-only mode no fallback is registered, so a non-native
        // peer is closed.
        foreach (var handler in _connectionHandlers)
        {
            if (handler.CanHandle(magicBuffer))
            {
                await handler.HandleConnectionAsync(
                    stream, magicBuffer, new ConnectionContext(clientHost, endpoint, _drainCts.Token, listener), cancellationToken);
                return;
            }
        }

        Log.KafkaDisabled(_logger, endpoint);
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        Log.ShutdownStarting(_logger);
        _accepting.TrySetCanceled();
        foreach (var (socket, _) in _listeners)
            socket.Stop();
        Log.ShutdownStoppedListener(_logger);

        // The connections end by themselves from here: none takes a further request, and each closes when what it
        // had read is answered. The wait below is for requests under way, not for clients to go — it used to be
        // for the connections as they stood, and a connection with nothing under way, a peer's idle one as much
        // as a client's, held the broker for the whole shutdown timeout (#256).
        _drainCts.Cancel();

        if (_clientTasks.Count > 0)
        {
            Log.ShutdownWaitingForClients(_logger, _clientTasks.Count);
            var shutdownTimeout = TimeSpan.FromSeconds(_config.ShutdownTimeoutSeconds);

            try { await Task.WhenAll(_clientTasks).WaitAsync(shutdownTimeout); }
            catch (TimeoutException) { Log.ShutdownClientTimeout(_logger, _clientTasks.Count(t => !t.IsCompleted)); }
            catch (Exception ex) { Log.ShutdownClientError(_logger, ex); }
        }

        _shutdownCts.Cancel();

        // The connections that are still there end now, with their token and their socket, and the stop returns
        // when they have: it used to return while their handlers still ran, and what they logged afterwards met a
        // host that had taken its logging down — an ObjectDisposedException from the event log, which ended the
        // broker process with an unhandled exception instead of 0 (#304).
        foreach (var client in _clients.Keys)
        {
            try { client.Close(); }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException) { /* gone already */ }
        }

        try { await Task.WhenAll(_clientTasks); }
        catch (Exception ex) { Log.ShutdownClientError(_logger, ex); }

        Log.ShutdownDisposingResources(_logger);
        // Not _logManager: it is the HOST's, handed in through the constructor, and disposing it
        // here tore down the write pipeline and the retention/compaction tasks underneath an owner
        // that was still holding it. Every caller — both hosts and all three test fixtures —
        // already disposes it itself, so this only ever made the teardown order matter. Whoever
        // creates it disposes it; the same rule as the logger factory above.
        _tlsHandler?.Dispose();
        // Enterprise plugin: Kuestenlogik.Surgewave.Transport.SharedMemory
        // _nativeLoggerFactory is the HOST's and outlives this broker — disposing it would take
        // the host's logging down with the broker, and a host that runs two brokers would find
        // the second one silent. Whoever created it disposes it.
        _connectorRepositoryManager.Dispose();
        _shutdownCts.Dispose();
        _drainCts.Dispose();
        foreach (var (socket, _) in _listeners)
            socket.Dispose();

        _disposed = true;
        Log.ShutdownComplete(_logger);
    }
}
