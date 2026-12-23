using Kuestenlogik.Surgewave.Clustering.Replication;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// #60 Inc6b — the protocol-neutral broker-lifecycle loop: registers this broker with the controller
/// and heartbeats periodically, driving an injected <see cref="IBrokerLifecycleRpc"/> (native SRWV in
/// a plugin-free broker). It is the only broker-side registration sender, and the piece that actually
/// makes a broker JOIN — so a native-only broker becomes visible to the controller and the finalized
/// inter-broker protocol level can rise to native.
/// <para>
/// It no-ops on the controller/seed itself: the RPC resolves the controller and refuses to dial self,
/// so the lowest-id broker (which is already self-registered in <see cref="ClusterState"/> at startup)
/// simply finds no controller to register with and idles. Standalone (no <c>ClusterNodes</c>) idles too.
/// </para>
/// </summary>
public sealed partial class BrokerLifecycleLoop : IAsyncDisposable
{
    private readonly IBrokerLifecycleRpc _rpc;
    private readonly ClusteringConfig _config;
    private readonly ILogger<BrokerLifecycleLoop> _logger;
    private readonly Func<long> _metadataPosition;
    private readonly Func<IReadOnlyList<Guid>>? _offlineLogDirs;
    private readonly ClusterMembershipService? _membership;
    private readonly Func<Guid>? _directoryId;
    private readonly ClusterIdManager? _clusterIdentity;

    // Released to send the next heartbeat now rather than at the end of the interval (#162).
    private readonly SemaphoreSlim _heartbeatNow = new(0, 1);

    private readonly Guid _incarnationId = Guid.NewGuid();

    /// <summary>The incarnation this process registers with at the controller.</summary>
    public Guid IncarnationId => _incarnationId;
    private long _brokerEpoch = -1;
    private CancellationTokenSource? _cts;
    private Task? _loopTask;

    /// <param name="rpc">Sends the requests to the controller.</param>
    /// <param name="config">The configuration of the topic, by key.</param>
    /// <param name="logger">Receives what is worth logging.</param>
    /// <param name="metadataPosition">
    /// The index up to which this broker has consumed the metadata log: its Raft node's commit index. Sent with
    /// every heartbeat; the controller unfences the broker once it has reached its own registration entry.
    /// </param>
    /// <remarks>
    /// Required (#316). It was optional, for a push mode of metadata that had no position and that is gone; the
    /// shipped host did not pass it, reported 0 with every heartbeat and so stayed fenced for good.
    /// </remarks>
    /// <param name="offlineLogDirs">
    /// The ids of this broker's log directories that have failed (#162), sent with every heartbeat as Kafka's broker
    /// sends them; null for a broker without log directories of its own to report.
    /// </param>
    /// <param name="directoryId">
    /// The id of this broker's log directory, which it registers with (#347); null for a broker that names none.
    /// </param>
    /// <param name="clusterIdentity">
    /// This broker's cluster id, which it announces at registration (#203); without it, the configured one.
    /// </param>
    /// <param name="membership">
    /// This broker's own membership authority, which hears of its failed log directories while it is the controller and
    /// has nobody to send a heartbeat to (#312).
    /// </param>
    public BrokerLifecycleLoop(
        IBrokerLifecycleRpc rpc,
        ClusteringConfig config,
        ILogger<BrokerLifecycleLoop> logger,
        Func<long> metadataPosition,
        Func<IReadOnlyList<Guid>>? offlineLogDirs = null,
        ClusterIdManager? clusterIdentity = null,
        Func<Guid>? directoryId = null,
        ClusterMembershipService? membership = null)
    {
        _membership = membership;
        _directoryId = directoryId;
        _rpc = rpc;
        _config = config;
        _logger = logger;
        _metadataPosition = metadataPosition;
        _offlineLogDirs = offlineLogDirs;
        _clusterIdentity = clusterIdentity;
    }

    /// <summary>
    /// Sends the next heartbeat now instead of at the end of the interval — when a log directory fails (#162), as
    /// Kafka's broker schedules its next heartbeat immediately on a directory failure, so the controller moves the
    /// leaderships away while the interval would still be running.
    /// </summary>
    public void RequestHeartbeat()
    {
        try
        {
            _heartbeatNow.Release();
        }
        catch (SemaphoreFullException)
        {
            // One is already requested; the next heartbeat carries this one's news too.
        }
        catch (ObjectDisposedException)
        {
            // The loop has ended; there is no next heartbeat to bring forward.
        }
    }

    /// <summary>The broker epoch assigned by the controller, or -1 before a successful registration.</summary>
    public long BrokerEpoch => Interlocked.Read(ref _brokerEpoch);

    /// <summary>Registers the broker with the controller and keeps its session alive until it is stopped.</summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        // A configured controller quorum is a cluster too (#169). Gating on ClusterNodes alone
        // would leave a broker that was told only where the controllers are idling forever —
        // and that is the shape an observer is deployed in, since it does not need to know
        // every broker, only the quorum.
        if (string.IsNullOrEmpty(_config.ClusterNodes)
            && string.IsNullOrWhiteSpace(_config.ControllerQuorumVoters))
        {
            LogStandalone();
            return Task.CompletedTask;
        }

        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _loopTask = Task.Run(() => LifecycleLoopAsync(_cts.Token), _cts.Token);
        return Task.CompletedTask;
    }

    // Retry cadence while still trying to register (join fast, then settle into HeartbeatIntervalMs).
    private int RegistrationRetryMs => Math.Min(1000, _config.HeartbeatIntervalMs);

    /// <summary>
    /// One unified, PACED loop: while unregistered it attempts registration each
    /// <see cref="RegistrationRetryMs"/> (a joiner keeps trying until the controller is up; the
    /// seed/controller — which resolves no controller to dial — simply keeps failing harmlessly,
    /// never a tight spin); once registered it heartbeats each HeartbeatIntervalMs and drops back to
    /// re-registering on a stale epoch / not-controller / transport failure.
    /// </summary>
    private async Task LifecycleLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var delayMs = _config.HeartbeatIntervalMs;
            try
            {
                if (_offlineLogDirs?.Invoke() is { Count: > 0 } offline)
                    _membership?.ReportOwnOfflineLogDirs(offline);

                if (BrokerEpoch < 0)
                {
                    delayMs = RegistrationRetryMs;
                    var input = BuildRegistrationInput();
                    var outcome = await _rpc.RegisterAsync(input, ct).ConfigureAwait(false);
                    if (outcome.Status == ClusterRpcStatus.None)
                    {
                        Interlocked.Exchange(ref _brokerEpoch, outcome.BrokerEpoch);
                        LogRegistered(_config.BrokerId, outcome.BrokerEpoch);
                    }
                    else if (outcome.Status == ClusterRpcStatus.InconsistentClusterId)
                    {
                        // Another cluster's broker (#203). Retried as Kafka's broker retries it; told once.
                        if (_clusterIdentity?.ReportRefused(input.ClusterId) ?? true)
                            LogClusterIdRefused(input.ClusterId);
                    }
                    else
                    {
                        LogRegistrationPending(outcome.Status);
                    }
                }
                else
                {
                    var outcome = await _rpc.HeartbeatAsync(
                        new BrokerHeartbeatInput(
                            BrokerId: _config.BrokerId,
                            BrokerEpoch: BrokerEpoch,
                            // In Raft mode this is the committed index this broker has consumed,
                            // which the controller compares against the index of the broker's own
                            // registration entry — Kafka's rule, and its words: "we will only
                            // unfence a broker when its high watermark has reached its broker
                            // registration record".
                            CurrentMetadataOffset: _metadataPosition(),
                            WantFence: false,
                            WantShutDown: false,
                            OfflineLogDirs: _offlineLogDirs?.Invoke() ?? []),
                        ct).ConfigureAwait(false);

                    if (outcome.Status != ClusterRpcStatus.None)
                    {
                        // Stale epoch / not-controller / transport failure — drop back to re-register so
                        // we re-establish an epoch (and re-resolve the current controller).
                        LogHeartbeatRejected(outcome.Status);
                        Interlocked.Exchange(ref _brokerEpoch, -1);
                        delayMs = RegistrationRetryMs;
                    }
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogLoopError(ex);
                Interlocked.Exchange(ref _brokerEpoch, -1); // uncertain state — re-register
                delayMs = RegistrationRetryMs;
            }

            try
            {
                // The interval, or less when a heartbeat is asked for now (#162).
                await _heartbeatNow.WaitAsync(delayMs, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private BrokerRegistrationInput BuildRegistrationInput()
    {
        var listeners = new List<ListenerSpec>
        {
            new("PLAINTEXT", _config.Host, _config.Port, SecurityProtocol: 0),
        };
        if (_config.ReplicationPort != _config.Port)
            listeners.Add(new ListenerSpec("REPLICATION", _config.Host, _config.ReplicationPort, SecurityProtocol: 0));
        // After the broker's own, which the controller takes the first one for (#273).
        listeners.AddRange(_config.ClientListeners);

        // metadata.version from the one feature table ApiVersions reads too (#199); the controller
        // validates only inter.broker.protocol.
        var features = new List<FeatureSpec>
        {
            BrokerFeatureLevels.MetadataVersion.ToFeatureSpec(),
            InterBrokerProtocolFeature.LocalFeatureSpec,
        };

        return new BrokerRegistrationInput(
            BrokerId: _config.BrokerId,
            // This broker's id — configured, persisted or adopted from the metadata log — which the controller checks
            // against the log's (#203). None only on a broker that has never joined a cluster: it adopts the
            // cluster's from the log.
            ClusterId: _clusterIdentity?.ClusterId ?? _config.ClusterId ?? string.Empty,
            IncarnationId: _incarnationId,
            Listeners: listeners,
            Features: features,
            Rack: _config.Rack,
            PreviousBrokerEpoch: -1,
            DirectoryId: _directoryId?.Invoke() ?? Guid.Empty);
    }

    // Set by the first DisposeAsync. The shipped host stops this in its own order and its service provider
    // disposes it again; the second call cancelled a token source the first had disposed, and that
    // ObjectDisposedException ended the broker process with an unhandled exception instead of 0 (#304).
    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        if (_cts is null)
        {
            _heartbeatNow.Dispose();
            return;
        }

        await _cts.CancelAsync().ConfigureAwait(false);
        if (_loopTask is not null)
        {
            try { await _loopTask.ConfigureAwait(false); }
            catch (OperationCanceledException) { /* loop ended by disposal */ }
        }
        _cts.Dispose();
        _heartbeatNow.Dispose();
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "No cluster nodes configured — broker lifecycle loop idle (standalone)")]
    private partial void LogStandalone();

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} registered natively, epoch {Epoch}")]
    private partial void LogRegistered(int brokerId, long epoch);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Native registration pending ({Status}) — no controller reachable yet, will retry")]
    private partial void LogRegistrationPending(ClusterRpcStatus status);

    [LoggerMessage(Level = LogLevel.Error,
        Message = "The controller refused this broker's registration: cluster id {ClusterId} is not its cluster's (INCONSISTENT_CLUSTER_ID). The broker belongs to another cluster; point it at its own, or remove its data directory to join this one")]
    private partial void LogClusterIdRefused(string clusterId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Native heartbeat rejected ({Status}) — re-registering")]
    private partial void LogHeartbeatRejected(ClusterRpcStatus status);

    [LoggerMessage(Level = LogLevel.Error, Message = "Native lifecycle loop error")]
    private partial void LogLoopError(Exception ex);
}
