using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// Event arguments for broker health change events.
/// </summary>
public sealed class BrokerHealthEventArgs(int brokerId) : EventArgs
{
    /// <summary>
    /// The broker ID that changed state.
    /// </summary>
    public int BrokerId { get; } = brokerId;
}

/// <summary>
/// Async event handler delegate for broker health events.
/// </summary>
public delegate Task AsyncEventHandler<TEventArgs>(object sender, TEventArgs e) where TEventArgs : EventArgs;

/// <summary>
/// Manages broker heartbeating for failure detection.
/// Sends periodic heartbeats to all known brokers and tracks their health state.
/// </summary>
public sealed partial class HeartbeatManager : IAsyncDisposable
{
    private const short HeartbeatApiKey = 100; // Custom API key for heartbeat
    private const short HeartbeatApiVersion = 0;

    private readonly ILogger<HeartbeatManager> _logger;
    private readonly ClusterState _clusterState;
    private readonly ClusteringConfig _config;
    private readonly ConcurrentDictionary<int, BrokerHealthState> _brokerHealth = new();
    private readonly ConcurrentDictionary<int, TcpClient> _connections = new();

    // The heartbeat under way to each peer, if any: the next one to a peer is sent when this one is done.
    private readonly ConcurrentDictionary<int, Task> _heartbeatsUnderWay = new();

    // The failure handlers under way, which no health check waits for (#257).
    private readonly ConcurrentDictionary<Task, byte> _failuresUnderWay = new();
    private readonly Kuestenlogik.Surgewave.Core.Util.ChangeSignal _healthChanged = new();

    private CancellationTokenSource? _cts;
    private Task? _heartbeatTask;
    private Task? _monitorTask;
    private int _correlationId;

    /// <summary>
    /// Event raised when a broker is detected as failed.
    /// </summary>
    public event AsyncEventHandler<BrokerHealthEventArgs>? OnBrokerFailed;

    /// <summary>
    /// Event raised when a failed broker comes back online.
    /// </summary>
    public event AsyncEventHandler<BrokerHealthEventArgs>? OnBrokerRecovered;

    /// <summary>Creates the manager that sends heartbeats to the other brokers and watches theirs.</summary>
    public HeartbeatManager(
        ILogger<HeartbeatManager> logger,
        ClusterState clusterState,
        ClusteringConfig config)
    {
        _logger = logger;
        _clusterState = clusterState;
        _config = config;
    }

    /// <summary>
    /// Get the health state of a specific broker.
    /// </summary>
    public BrokerHealthState? GetBrokerHealth(int brokerId) =>
        _brokerHealth.TryGetValue(brokerId, out var state) ? state : null;

    /// <summary>
    /// Get all broker health states.
    /// </summary>
    public IReadOnlyDictionary<int, BrokerHealthState> AllBrokerHealth => _brokerHealth;

    /// <summary>
    /// Completes at the next change of a peer's health: a peer watched for the first time, reported failed, or
    /// recovered. Take it before looking, then await it.
    /// </summary>
    public Task HealthChanged => _healthChanged.Next;

    /// <summary>
    /// Check if a broker is currently alive. The local broker always is: we are running.
    /// </summary>
    /// <remarks>
    /// The health map deliberately holds peers only — a record for ourselves would be timed out by
    /// <see cref="CheckBrokerHealthAsync"/> and reported as our own failure — so the local id has to
    /// be answered here instead of looked up. Without it every caller asking "is this replica alive"
    /// about a replica that happens to be us gets "no", which is never true and is exactly wrong at
    /// the moments that matter: the local broker is the one candidate whose liveness is certain.
    /// A peer with no record still answers false: not observed is not the same as known alive. A peer has a record
    /// from the first heartbeat sent to it (<see cref="Track"/>), and counts as alive until it has failed to answer
    /// for the heartbeat timeout.
    /// </remarks>
    public bool IsBrokerAlive(int brokerId) =>
        brokerId == _config.BrokerId ||
        (_brokerHealth.TryGetValue(brokerId, out var state) && state.IsAlive);

    /// <summary>Starts sending heartbeats and watching those of the others.</summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        // Initialize health state for all known brokers
        foreach (var (brokerId, _) in _clusterState.Brokers)
        {
            if (brokerId != _config.BrokerId)
            {
                _ = Track(brokerId);
            }
        }

        // Start heartbeat sender loop
        _heartbeatTask = Task.Run(() => HeartbeatLoopAsync(_cts.Token), _cts.Token);

        // Start health monitor loop
        _monitorTask = Task.Run(() => MonitorLoopAsync(_cts.Token), _cts.Token);

        LogHeartbeatManagerStarted(_config.HeartbeatIntervalMs, _config.HeartbeatTimeoutMs);
        return Task.CompletedTask;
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

        _cts?.Cancel();

        if (_heartbeatTask != null)
        {
            try { await _heartbeatTask; } catch (OperationCanceledException) { }
        }

        if (_monitorTask != null)
        {
            try { await _monitorTask; } catch (OperationCanceledException) { }
        }

        // A failure that was reported is handled to its end, as when the monitor awaited it. Each logs its own error.
        await Task.WhenAll(_failuresUnderWay.Keys).ConfigureAwait(false);

        // Cancelled above; each ends by recording its failure.
        await Task.WhenAll(_heartbeatsUnderWay.Values).ConfigureAwait(false);

        // Close all connections
        foreach (var (_, client) in _connections)
        {
            client.Dispose();
        }
        _connections.Clear();

        _cts?.Dispose();
    }

    /// <summary>
    /// Process an incoming heartbeat request and return a response.
    /// </summary>
    public HeartbeatResponse ProcessHeartbeat(HeartbeatRequest request)
    {
        var brokerId = request.BrokerId;

        // Update or create health state for the sending broker
        var healthState = Track(brokerId);

        var wasAlive = healthState.IsAlive;
        healthState.RecordHeartbeat(request.BrokerEpoch);

        if (!wasAlive)
        {
            _healthChanged.Notify();
            LogBrokerRecovered(brokerId);
            _ = Task.Run(async () =>
            {
                if (OnBrokerRecovered != null)
                    await OnBrokerRecovered(this, new BrokerHealthEventArgs(brokerId));
            });
        }

        return new HeartbeatResponse(
            _config.BrokerId,
            0, // Our broker epoch
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            _clusterState.ControllerId == _config.BrokerId
        );
    }

    private async Task HeartbeatLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                SendHeartbeats(ct);
                await Task.Delay(_config.HeartbeatIntervalMs, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogHeartbeatLoopError(ex);
            }
        }
    }

    private async Task MonitorLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(1000, ct); // Check every second
                // Not awaited: the task is the handling of the failures found, and the next check must find a
                // further one while that runs (#257).
                _ = CheckBrokerHealthAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogMonitorLoopError(ex);
            }
        }
    }

    /// <summary>
    /// One round: a heartbeat to every peer that is not still answering its last one. Does not wait for them.
    /// </summary>
    /// <remarks>
    /// Each peer on its own (#251). The round used to end when every peer had answered or failed, and the next one
    /// began an interval after that: a peer that did not answer — three connect attempts of five seconds to a host
    /// that drops packets, or the heartbeat timeout on a connection that stays silent — held the round, and the
    /// peers that had answered at once got their next heartbeat later than the timeout they are given. They were
    /// reported failed, and the controller took live brokers out of the ISRs and moved their leaderships.
    /// </remarks>
    private void SendHeartbeats(CancellationToken ct)
    {
        foreach (var (brokerId, broker) in _clusterState.Brokers)
        {
            if (brokerId == _config.BrokerId)
                continue;

            _ = Track(brokerId);

            if (_heartbeatsUnderWay.TryGetValue(brokerId, out var underWay) && !underWay.IsCompleted)
                continue;

            _heartbeatsUnderWay[brokerId] = SendHeartbeatToBrokerAsync(brokerId, broker, ct);
        }
    }

    private async Task SendHeartbeatToBrokerAsync(int brokerId, BrokerNode broker, CancellationToken ct)
    {
        try
        {
            var client = await GetOrCreateConnectionAsync(brokerId, broker.Host, broker.ReplicationPort, ct);
            if (client == null || !client.Connected)
            {
                RecordHeartbeatFailure(brokerId);
                return;
            }

            var request = new HeartbeatRequest(
                _config.BrokerId,
                0, // Our broker epoch
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                _clusterState.ControllerId,
                _clusterState.ControllerEpoch
            );

            var correlationId = Interlocked.Increment(ref _correlationId);
            var requestBytes = SerializeHeartbeatRequest(request, correlationId);

            // NOT disposed here: NetworkStream owns the socket, so disposing it every round would
            // close the connection we just cached in _connections — leaving a dead TcpClient behind
            // that the next round replaces without disposing. That is a reconnect plus a leaked
            // handle per peer per interval. The client is owned by _connections and disposed there.
            var stream = client.GetStream();

            // Set timeout for the operation
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(_config.HeartbeatTimeoutMs);

            await stream.WriteAsync(requestBytes, cts.Token);
            await stream.FlushAsync(cts.Token);

            var response = await ReadHeartbeatResponseAsync(stream, cts.Token);
            if (response != null)
            {
                var healthState = Track(brokerId);
                var wasAlive = healthState.IsAlive;
                healthState.RecordHeartbeat(response.BrokerEpoch);

                if (!wasAlive)
                {
                    _healthChanged.Notify();
                    LogBrokerRecovered(brokerId);
                    if (OnBrokerRecovered != null)
                        await OnBrokerRecovered(this, new BrokerHealthEventArgs(brokerId));
                }
            }
            else
            {
                RecordHeartbeatFailure(brokerId);
            }
        }
        catch (Exception ex)
        {
            LogHeartbeatSendError(brokerId, ex);
            RecordHeartbeatFailure(brokerId);

            // Remove failed connection
            if (_connections.TryRemove(brokerId, out var oldClient))
            {
                oldClient.Dispose();
            }
        }
    }

    private async Task<TcpClient?> GetOrCreateConnectionAsync(int brokerId, string host, int replicationPort, CancellationToken ct)
    {
        if (_connections.TryGetValue(brokerId, out var existing) && existing.Connected)
            return existing;

        const int maxRetries = 3;
        var delayMs = RetryHelper.DefaultInitialDelayMs;

        for (var attempt = 1; attempt <= maxRetries; attempt++)
        {
            try
            {
                var client = new TcpClient();

                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                cts.CancelAfter(5000); // 5 second connection timeout

                await client.ConnectAsync(host, replicationPort, cts.Token);

                _connections[brokerId] = client;
                LogConnectedToBroker(brokerId, host, replicationPort);
                return client;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return null;
            }
            catch (Exception ex)
            {
                if (attempt < maxRetries)
                {
                    LogConnectionRetry(brokerId, host, replicationPort, attempt);
                    await Task.Delay(delayMs, ct);
                    delayMs *= 2;
                }
                else
                {
                    LogConnectionFailed(brokerId, host, replicationPort, ex);
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Starts watching <paramref name="brokerId"/> unless it is watched already: from here on it is alive until it has
    /// failed to answer for the heartbeat timeout, or <see cref="ClusteringConfig.MaxHeartbeatFailures"/> times in a row.
    /// </summary>
    /// <remarks>
    /// Every broker this one sends a heartbeat to is watched from the first heartbeat on, as Kafka's controller gives
    /// every registered broker one session timeout from the moment it takes office. The record used to be made at the
    /// start, for the brokers known then, and otherwise by the first heartbeat a peer answered or sent — so a broker
    /// that learned of a peer after its heartbeat manager had started (the embedded runtime reads its cluster nodes
    /// after it; a broker that registers later) and never heard from it sent it heartbeats for good, counted none of
    /// the failures and never reported it failed. A controller in that state left a dead broker in every ISR and
    /// leading its partitions.
    /// </remarks>
    private BrokerHealthState Track(int brokerId)
    {
        if (_brokerHealth.TryGetValue(brokerId, out var watched))
            return watched;

        var added = _brokerHealth.GetOrAdd(brokerId, static id => new BrokerHealthState { BrokerId = id });
        _healthChanged.Notify();
        return added;
    }

    private void RecordHeartbeatFailure(int brokerId)
    {
        if (_brokerHealth.TryGetValue(brokerId, out var state))
        {
            state.RecordFailure();
        }
    }

    /// <summary>
    /// One health check: every watched peer that has not answered for the heartbeat timeout, or has failed
    /// <see cref="ClusteringConfig.MaxHeartbeatFailures"/> times in a row, is marked failed and reported.
    /// </summary>
    /// <returns>
    /// The handling of the failures this check found. The check itself is over when the method returns.
    /// </returns>
    /// <remarks>
    /// Detection does not wait for handling (#257). The handler of a failure can run for as long as the controller
    /// needs to decide, one commit per partition; it used to be awaited before the next peer was looked at, so a
    /// second broker that failed meanwhile was found only when the first was dealt with. The controller handles one
    /// failure after the other all the same, in a queue of its own.
    /// A manager that has been stopped finds nothing further: its broker is shutting down, and has by then taken down
    /// what handles a failure.
    /// </remarks>
    internal Task CheckBrokerHealthAsync(CancellationToken ct)
    {
        if (ct.IsCancellationRequested)
            return Task.FromCanceled(ct);

        var found = new List<Task>();
        foreach (var (brokerId, state) in _brokerHealth)
        {
            if (state.IsAlive &&
                (state.ShouldMarkFailed(_config.HeartbeatTimeoutMs) ||
                 state.ConsecutiveFailures >= _config.MaxHeartbeatFailures))
            {
                state.MarkFailed();
                _healthChanged.Notify();
                LogBrokerFailed(brokerId, state.TimeSinceLastHeartbeatMs, state.ConsecutiveFailures);

                if (OnBrokerFailed is { } report)
                    found.Add(ReportFailure(report, brokerId));
            }
        }

        return Task.WhenAll(found);
    }

    private Task ReportFailure(AsyncEventHandler<BrokerHealthEventArgs> report, int brokerId)
    {
        // On a thread of its own: what a handler does before its first await is not to hold up the check either.
        var handling = Task.Run(async () =>
        {
            try
            {
                // Every handler's task: awaiting the event itself waits for the last one only.
                var args = new BrokerHealthEventArgs(brokerId);
                await Task.WhenAll(report.GetInvocationList()
                    .Select(handler => ((AsyncEventHandler<BrokerHealthEventArgs>)handler)(this, args))).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LogFailureHandlingError(brokerId, ex);
            }
        }, CancellationToken.None);

        _failuresUnderWay[handling] = 0;
        _ = handling.ContinueWith(
            done => _failuresUnderWay.TryRemove(done, out _),
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return handling;
    }

    private byte[] SerializeHeartbeatRequest(HeartbeatRequest request, int correlationId)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);

        // Reserve space for size
        writer.Write(0);

        // API Key
        writer.Write(BinaryPrimitives.ReverseEndianness(HeartbeatApiKey));

        // API Version
        writer.Write(BinaryPrimitives.ReverseEndianness(HeartbeatApiVersion));

        // Correlation ID
        writer.Write(BinaryPrimitives.ReverseEndianness(correlationId));

        // Client ID (null)
        writer.Write(BinaryPrimitives.ReverseEndianness((short)-1));

        // Heartbeat fields
        writer.Write(BinaryPrimitives.ReverseEndianness(request.BrokerId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.BrokerEpoch));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Timestamp));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.ControllerId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.ControllerEpoch));

        var bytes = ms.ToArray();

        // Write size at beginning
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(0, 4), bytes.Length - 4);

        return bytes;
    }

    private async Task<HeartbeatResponse?> ReadHeartbeatResponseAsync(NetworkStream stream, CancellationToken ct)
    {
        try
        {
            // Read the 4-byte size prefix EXACTLY — a single ReadAsync may legally return 1-3
            // bytes, and parsing a torn prefix desyncs the connection (#77).
            var sizeBuffer = new byte[4];
            var read = await stream.ReadAtLeastAsync(sizeBuffer, 4, throwOnEndOfStream: false, ct);
            if (read < 4)
                return null;

            var size = BinaryPrimitives.ReadInt32BigEndian(sizeBuffer);
            if (size <= 0 || size > 1024)
                return null;

            // Read body
            var body = new byte[size];
            await stream.ReadExactlyAsync(body, ct);

            return ParseHeartbeatResponse(body);
        }
        catch
        {
            return null;
        }
    }

    private static HeartbeatResponse? ParseHeartbeatResponse(byte[] data)
    {
        if (data.Length < 20)
            return null;

        var offset = 0;

        // Correlation ID (skip)
        offset += 4;

        // Broker ID
        var brokerId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Broker Epoch
        var brokerEpoch = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Timestamp
        var timestamp = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
        offset += 8;

        // Is Controller
        var isController = data[offset] != 0;

        return new HeartbeatResponse(brokerId, brokerEpoch, timestamp, isController);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Heartbeat manager started (interval={IntervalMs}ms, timeout={TimeoutMs}ms)")]
    private partial void LogHeartbeatManagerStarted(int intervalMs, int timeoutMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Connected to broker {BrokerId} at {Host}:{Port}")]
    private partial void LogConnectedToBroker(int brokerId, string host, int port);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to connect to broker {BrokerId} at {Host}:{Port}")]
    private partial void LogConnectionFailed(int brokerId, string host, int port, Exception ex);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Connection to broker {BrokerId} at {Host}:{Port} failed on attempt {Attempt}, retrying")]
    private partial void LogConnectionRetry(int brokerId, string host, int port, int attempt);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Broker {BrokerId} marked as FAILED (no heartbeat for {Ms}ms, failures={Failures})")]
    private partial void LogBrokerFailed(int brokerId, long ms, int failures);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} recovered")]
    private partial void LogBrokerRecovered(int brokerId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Error sending heartbeat to broker {BrokerId}")]
    private partial void LogHeartbeatSendError(int brokerId, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in heartbeat loop")]
    private partial void LogHeartbeatLoopError(Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error handling the failure of broker {BrokerId}")]
    private partial void LogFailureHandlingError(int brokerId, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in monitor loop")]
    private partial void LogMonitorLoopError(Exception ex);
}
