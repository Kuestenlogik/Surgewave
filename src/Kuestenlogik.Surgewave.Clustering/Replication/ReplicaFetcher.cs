using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Fetches data from leader replicas for partitions where this broker is a follower.
/// </summary>
public sealed partial class ReplicaFetcher : IAsyncDisposable
{
    private readonly ILogger _logger;
    private readonly ClusterState _clusterState;
    private readonly LogManager _logManager;
    private readonly ReplicaManager _replicaManager;
    private readonly ClusteringConfig _config;
    private readonly IPeerTransport _peerTransport;
    private readonly IClusteringMetrics? _metrics;

    private readonly ConcurrentDictionary<int, LeaderConnection> _leaderConnections = new();
    private readonly ConcurrentDictionary<TopicPartition, FetchState> _fetchStates = new();
    private readonly ConcurrentDictionary<int, LeaderFetchGate> _leaderGates = new();

    /// <summary>Upper bound on the per-leader backoff, so a peer that comes back is picked up promptly.</summary>
    private static readonly TimeSpan MaxLeaderBackoff = TimeSpan.FromSeconds(30);

    /// <summary>How often the fetcher looks for leaders to fetch from: new ones, and those that failed.</summary>
    private static readonly TimeSpan LeaderCheckInterval = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// How long past the wait it asked for a leader may take with its answer: Kafka's <c>replica.socket.timeout.ms</c>.
    /// A fetch stands at the leader most of the time, and a host that vanishes says nothing to a peer that only reads.
    /// </summary>
    internal TimeSpan ResponseTimeout { get; init; } = TimeSpan.FromSeconds(30);

    private CancellationTokenSource? _cts;
    private Task? _fetchLoopTask;

    /// <summary>
    /// How long a leader may hold a fetch it has nothing for, and so the pace of fetches that bring nothing: a leader
    /// that answers those at once is not asked again before this has passed.
    /// </summary>
    public TimeSpan FetchInterval { get; set; }

    /// <summary>The most bytes one fetch asks for of a partition.</summary>
    public int MaxFetchBytes { get; set; }

    /// <summary>Creates the fetcher that copies partitions from their leaders.</summary>
    public ReplicaFetcher(
        ILogger logger,
        ClusterState clusterState,
        LogManager logManager,
        ReplicaManager replicaManager,
        ClusteringConfig config,
        IPeerTransport peerTransport,
        IClusteringMetrics? metrics = null)
    {
        _logger = logger;
        _clusterState = clusterState;
        _logManager = logManager;
        _replicaManager = replicaManager;
        _config = config;
        _peerTransport = peerTransport;
        _metrics = metrics;
        FetchInterval = TimeSpan.FromMilliseconds(config.ReplicaFetchWaitMaxMs);
        MaxFetchBytes = config.ReplicaFetchMaxBytes;
    }

    /// <summary>Starts the fetcher.</summary>
    public Task StartAsync(CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _fetchLoopTask = Task.Run(() => FetchLoopAsync(_cts.Token), _cts.Token);
        return Task.CompletedTask;
    }

    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        _cts?.Cancel();

        if (_fetchLoopTask != null)
        {
            try { await _fetchLoopTask; } catch (OperationCanceledException) { }
        }

        // The loop has ended, so no leader's fetches begin after this.
        await Task.WhenAll(_leaderGates.Values.Select(g => g.Fetches));

        foreach (var conn in _leaderConnections.Values)
        {
            await conn.DisposeAsync();
        }

        _leaderConnections.Clear();
        _cts?.Dispose();
    }

    /// <summary>Begins to copy the partition from the given leader.</summary>
    public void StartFetching(TopicPartition tp, int leaderId)
    {
        var state = new FetchState
        {
            TopicPartition = tp,
            LeaderId = leaderId,
            FetchOffset = GetLocalLogEndOffset(tp),
            IsActive = true
        };

        _fetchStates[tp] = state;
        LogStartedFetching(tp.Topic, tp.Partition, leaderId, state.FetchOffset);
    }

    /// <summary>Stops copying the partition.</summary>
    public void StopFetching(TopicPartition tp)
    {
        if (_fetchStates.TryRemove(tp, out var state))
        {
            state.IsActive = false;
            LogStoppedFetching(tp.Topic, tp.Partition);
        }
    }

    /// <summary>The fetches from a leader that are under way, for a test to wait for their end.</summary>
    internal Task FetchesFrom(int leaderId) => _leaderGates.TryGetValue(leaderId, out var gate) ? gate.Fetches : Task.CompletedTask;

    private long GetLocalLogEndOffset(TopicPartition tp)
    {
        var replica = _replicaManager.GetReplica(tp);
        return replica?.LogEndOffset ?? 0;
    }

    private async Task FetchLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                // Each leader is dispatched on its own schedule and NOT awaited here. The previous
                // shape awaited Task.WhenAll over every leader, which made the round only as fast as
                // its slowest peer: a dead leader burns three connection attempts with backoff
                // inside that await, and every healthy leader on this broker stopped replicating for
                // the duration. Replication lag from an unrelated partition is not something a
                // follower should inherit.
                //
                // Concurrency stays bounded by the per-leader gate rather than by the join: at most
                // one fetch is in flight per leader, and a failing leader is backed off so it stops
                // paying the connection cost every 500 ms. A leader that answers keeps its gate and is
                // asked again without this loop.
                var now = DateTimeOffset.UtcNow;
                foreach (var leaderId in _fetchStates.Values.Where(s => s.IsActive).Select(s => s.LeaderId).Distinct())
                {
                    var gate = _leaderGates.GetOrAdd(leaderId, static _ => new LeaderFetchGate());

                    if (now < gate.NextAttemptUtc)
                        continue;

                    if (!gate.TryEnter())
                        continue;

                    gate.Fetches = FetchFromLeaderGuardedAsync(leaderId, gate, ct);
                }

                await Task.Delay(LeaderCheckInterval, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogFetchLoopError(ex);
                await Task.Delay(TimeSpan.FromSeconds(1), ct);
            }
        }
    }

    /// <summary>
    /// Fetches from one leader for as long as it answers and leads something this broker follows, then releases its gate.
    /// </summary>
    /// <remarks>
    /// <para>The next fetch goes out as soon as the last one is stored. It is what tells the leader how far this
    /// follower is, and a producer with <c>acks=all</c> waits for that: with a pause between the fetches it waited out
    /// the pause.</para>
    /// <para>Deliberately fire-and-forget from the loop's point of view — see the comment there. It cannot
    /// leak an exception, because <see cref="FetchFromLeaderAsync"/> swallows everything and reports
    /// through its return value instead.</para>
    /// </remarks>
    private async Task FetchFromLeaderGuardedAsync(int leaderId, LeaderFetchGate gate, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var partitions = _fetchStates.Values.Where(s => s.IsActive && s.LeaderId == leaderId).ToList();
                if (partitions.Count == 0)
                    return;

                var started = Stopwatch.GetTimestamp();
                if (await FetchFromLeaderAsync(leaderId, partitions, ct).ConfigureAwait(false) is not { } advanced)
                {
                    if (!ct.IsCancellationRequested)
                        gate.RecordFailure(FetchInterval, MaxLeaderBackoff);
                    return;
                }

                gate.RecordSuccess();

                // Nothing new, and sooner than the leader was allowed to take: it does not hold a fetch (a broker of an
                // earlier version), or answered with an error. Asked again at once it would be asked without end.
                var left = FetchInterval - Stopwatch.GetElapsedTime(started);
                if (!advanced && left > TimeSpan.Zero)
                    await Task.Delay(left, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
        finally
        {
            gate.Exit();
        }
    }

    /// <summary>
    /// Fetches once. Returns whether the fetch brought a partition forward, or null when this leader could not be
    /// reached or the fetch threw.
    /// </summary>
    private async Task<bool?> FetchFromLeaderAsync(int leaderId, List<FetchState> partitions, CancellationToken ct)
    {
        try
        {
            var connection = await GetOrCreateConnectionAsync(leaderId, ct);
            if (connection == null)
                return null;

            // Build fetch request
            var fetchRequest = BuildFetchRequest(partitions);

            // Send request and get response. The response owns the pooled body its record slices point
            // into; dispose it only after ProcessFetchResponseAsync has appended every batch.
            using var answered = CancellationTokenSource.CreateLinkedTokenSource(ct);
            answered.CancelAfter(FetchInterval + ResponseTimeout);
            using var response = await connection.SendFetchRequestAsync(fetchRequest, answered.Token);

            // Process response
            return await ProcessFetchResponseAsync(partitions, response, ct);
        }
        catch (Exception ex)
        {
            // This broker stops, with a fetch standing at the leader as there nearly always is one.
            if (!ct.IsCancellationRequested)
                LogFetchFromLeaderError(leaderId, ex);

            // Remove connection on error
            if (_leaderConnections.TryRemove(leaderId, out var conn))
            {
                await conn.DisposeAsync();
            }

            return null;
        }
    }

    /// <summary>
    /// Per-leader admission and backoff for the fetch loop.
    /// </summary>
    /// <remarks>
    /// Two jobs. <see cref="TryEnter"/> keeps at most one fetch in flight per leader, which is what
    /// lets the loop dispatch without awaiting — a slow peer occupies its own gate instead of the
    /// whole round. The backoff then stops a peer that is simply gone from paying three connection
    /// attempts every fetch interval.
    /// </remarks>
    internal sealed class LeaderFetchGate
    {
        private int _inFlight;
        private int _consecutiveFailures;

        /// <summary>The fetches that hold the gate, or held it last.</summary>
        public Task Fetches { get; set; } = Task.CompletedTask;

        public DateTimeOffset NextAttemptUtc { get; private set; } = DateTimeOffset.MinValue;

        public bool TryEnter() => Interlocked.CompareExchange(ref _inFlight, 1, 0) == 0;

        public void Exit() => Volatile.Write(ref _inFlight, 0);

        public void RecordSuccess()
        {
            _consecutiveFailures = 0;
            NextAttemptUtc = DateTimeOffset.MinValue;
        }

        public void RecordFailure(TimeSpan fetchInterval, TimeSpan maxBackoff)
        {
            // Capped at 2^6 so the shift cannot overflow the multiplier on a long-dead peer.
            var failures = Math.Min(++_consecutiveFailures, 6);
            var delayMs = Math.Min(
                fetchInterval.TotalMilliseconds * (1 << failures),
                maxBackoff.TotalMilliseconds);
            NextAttemptUtc = DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(delayMs);
        }
    }

    private ReplicaFetchRequest BuildFetchRequest(List<FetchState> partitions)
    {
        var topics = partitions
            .GroupBy(p => p.TopicPartition.Topic)
            .Select(g => new ReplicaFetchRequest.TopicData
            {
                Topic = g.Key,
                Partitions = g.Select(p => new ReplicaFetchRequest.PartitionData
                {
                    Partition = p.TopicPartition.Partition,
                    FetchOffset = p.FetchOffset,
                    LastFetchedEpoch = _logManager.GetLog(p.TopicPartition)?.LastLeaderEpoch ?? -1,
                    PartitionMaxBytes = MaxFetchBytes
                }).ToList()
            })
            .ToList();

        return new ReplicaFetchRequest
        {
            ReplicaId = _config.BrokerId,
            MaxWaitMs = (int)FetchInterval.TotalMilliseconds,
            MinBytes = 1,
            MaxBytes = MaxFetchBytes * partitions.Count,
            IsolationLevel = 0, // READ_UNCOMMITTED for replication
            Topics = topics
        };
    }

    /// <summary>Stores what the leader sent. Returns whether that brought a partition forward.</summary>
    private async Task<bool> ProcessFetchResponseAsync(List<FetchState> partitions, ReplicaFetchResponse response, CancellationToken ct)
    {
        var asked = partitions.ToHashSet();
        var advanced = false;
        foreach (var topicResponse in response.Topics)
        {
            foreach (var partitionResponse in topicResponse.Partitions)
            {
                var tp = new TopicPartition
                {
                    Topic = topicResponse.Topic,
                    Partition = partitionResponse.Partition
                };

                // Another state than the one asked for: the partition went to another leader, or to this one again,
                // while the fetch stood there. What the leader of before says of it no longer counts.
                if (!_fetchStates.TryGetValue(tp, out var state) || !asked.Contains(state))
                    continue;

                if (partitionResponse.ErrorCode != 0)
                {
                    LogFetchPartitionError(tp.Topic, tp.Partition, partitionResponse.ErrorCode);
                    continue;
                }

                if (partitionResponse.Diverging is { } diverging)
                {
                    advanced |= DropWhatTheLeaderHasNot(tp, state, diverging);
                    continue;
                }

                if (partitionResponse.LogStartOffset > state.FetchOffset)
                {
                    advanced |= RestartAtLeadersStart(tp, state, partitionResponse.LogStartOffset);
                    continue;
                }

                FollowLeadersStart(tp, partitionResponse.LogStartOffset);

                // Append fetched data to local log
                if (partitionResponse.RecordBatch.Length > 0)
                {
                    var before = state.FetchOffset;
                    await AppendFetchedDataAsync(tp, state, partitionResponse, ct);
                    advanced |= state.FetchOffset > before;
                }
                else
                {
                    // An empty response is a report too: this follower asked, the leader had
                    // nothing, so the two are level. Saying so is what puts an idle partition's
                    // followers in the ISR — until now the position was only reported from
                    // AppendFetchedDataAsync, so a partition that never received a record kept
                    // ISR = {leader} forever. Which reads as a test nuisance and is an
                    // availability bug: a graceful shutdown of that leader finds no eligible
                    // successor ("No eligible leader in ISR"), and the partition is left with no
                    // leader at all while two healthy, fully caught-up replicas stand by (#180).
                    _replicaManager.UpdateFollowerFetchPosition(tp, _config.BrokerId, state.FetchOffset);
                }

                // Update high watermark from leader
                state.LeaderHighWatermark = partitionResponse.HighWatermark;
                _logManager.GetLog(tp)?.AdvanceHighWatermark(partitionResponse.HighWatermark);
            }
        }

        return advanced;
    }

    /// <summary>
    /// Drops the records this broker has and the leader does not (KIP-101): written by a leader that failed before they
    /// were replicated. Returns whether there were any, so that the leader is asked again at once.
    /// </summary>
    private bool DropWhatTheLeaderHasNot(TopicPartition tp, FetchState state, EpochEnd leadersEnd)
    {
        var log = _logManager.GetOrCreateLog(tp);
        var end = log.NextOffset;
        var epoch = log.LastLeaderEpoch;

        // Up to where both have records of the same epoch. Where this broker has none of the leader's epoch, up to the
        // end of the last one before it: the leader is then asked about that one.
        var ownEnd = log.EndOfLeaderEpoch(leadersEnd.Epoch)?.Offset ?? end;
        var cut = log.DropFrom(Math.Min(leadersEnd.Offset, ownEnd));
        state.FetchOffset = cut;
        if (_replicaManager.GetReplica(tp) is { } replica)
            replica.LogEndOffset = cut;
        if (cut < end)
            LogDroppedDivergingRecords(tp.Topic, tp.Partition, cut, end, state.LeaderId);
        return cut < end || log.LastLeaderEpoch < epoch;
    }

    /// <summary>
    /// Lets go of what was deleted at the leader, by retention or by DeleteRecords: it would be back once this broker
    /// leads the partition.
    /// </summary>
    private void FollowLeadersStart(TopicPartition tp, long leadersStart)
    {
        if (_logManager.GetLog(tp) is PartitionLog log && log.LogStartOffset < leadersStart)
            log.DeleteRecordsToOffset(leadersStart);
    }

    /// <summary>
    /// Goes on at the start of the leader's log, which lies behind the end of this one: retention has taken there what
    /// this broker would ask for next.
    /// </summary>
    private bool RestartAtLeadersStart(TopicPartition tp, FetchState state, long leadersStart)
    {
        var log = _logManager.GetOrCreateLog(tp);
        var end = log.NextOffset;
        state.FetchOffset = log.RestartAt(leadersStart);
        if (_replicaManager.GetReplica(tp) is { } replica)
            replica.LogEndOffset = state.FetchOffset;
        LogRestartedAtLeadersStart(tp.Topic, tp.Partition, leadersStart, end, state.LeaderId);
        return state.FetchOffset == leadersStart;
    }

    private async Task AppendFetchedDataAsync(
        TopicPartition tp,
        FetchState state,
        ReplicaFetchResponse.PartitionResponse partitionResponse,
        CancellationToken ct)
    {
        var data = partitionResponse.RecordBatch;
        if (data.Length < 12)
            return;

        // Parse base offset from record batch
        var baseOffset = BinaryPrimitives.ReadInt64BigEndian(data.Span[..8]);

        // Append to local log. AppendAsync now returns the log-end offset after
        // the whole batch (baseOffset + recordCount), which is exactly the next
        // offset to fetch — so no +1 here, otherwise multi-record batches would
        // skip records and the follower could never catch the leader (#69).
        var appendedOffset = await _replicaManager.AppendAsync(tp, data, ct);

        // Update fetch offset for next request
        state.FetchOffset = appendedOffset;
        state.LastFetchTime = DateTimeOffset.UtcNow;

        // Notify replica manager that we fetched up to this offset
        // (leader uses this to track ISR)
        var partitionState = _clusterState.GetPartitionState(tp);
        if (partitionState != null)
        {
            _replicaManager.UpdateFollowerFetchPosition(tp, _config.BrokerId, state.FetchOffset);
        }

        // How much ONE fetch ingested. The response may carry several concatenated record
        // batches, and AppendAsync returns the log end after all of them, so the span is exactly
        // what this single round trip moved — the difference between a follower keeping pace and
        // one catching up in bulk, which the byte count alone cannot tell apart (#177 follow-up).
        _metrics?.RecordReplicationFetch(tp.Topic, tp.Partition, appendedOffset - baseOffset);

        LogFetchedData(tp.Topic, tp.Partition, baseOffset, data.Length);
    }

    private async Task<LeaderConnection?> GetOrCreateConnectionAsync(int leaderId, CancellationToken ct)
    {
        if (_leaderConnections.TryGetValue(leaderId, out var existing) && existing.IsConnected)
            return existing;

        var broker = _clusterState.GetBroker(leaderId);
        if (broker == null)
        {
            LogBrokerNotFound(leaderId);
            return null;
        }

        const int maxRetries = 3;
        var delayMs = RetryHelper.DefaultInitialDelayMs;

        for (var attempt = 1; attempt <= maxRetries; attempt++)
        {
            try
            {
                var connection = new LeaderConnection(broker, _peerTransport, _logger);
                await connection.ConnectAsync(ct);

                _leaderConnections[leaderId] = connection;
                return connection;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return null;
            }
            catch (Exception ex)
            {
                if (attempt < maxRetries)
                {
                    LogConnectionRetry(leaderId, attempt);
                    await Task.Delay(delayMs, ct);
                    delayMs *= 2;
                }
                else
                {
                    LogConnectionFailed(leaderId, ex);
                }
            }
        }

        return null;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Started fetching {Topic}-{Partition} from leader {LeaderId} at offset {Offset}")]
    private partial void LogStartedFetching(string topic, int partition, int leaderId, long offset);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Stopped fetching {Topic}-{Partition}")]
    private partial void LogStoppedFetching(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in fetch loop")]
    private partial void LogFetchLoopError(Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error fetching from leader {LeaderId}")]
    private partial void LogFetchFromLeaderError(int leaderId, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Dropped the records of {Topic}-{Partition} from offset {Offset} to {End}: leader {LeaderId} does not have them")]
    private partial void LogDroppedDivergingRecords(string topic, int partition, long offset, long end, int leaderId);

    [LoggerMessage(Level = LogLevel.Information, Message = "{Topic}-{Partition} goes on at offset {Offset}, where the log of leader {LeaderId} starts; this one ended at {End}")]
    private partial void LogRestartedAtLeadersStart(string topic, int partition, long offset, long end, int leaderId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Fetch error for {Topic}-{Partition}: {ErrorCode}")]
    private partial void LogFetchPartitionError(string topic, int partition, short errorCode);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Fetched {Topic}-{Partition} offset={BaseOffset} size={Size}")]
    private partial void LogFetchedData(string topic, int partition, long baseOffset, int size);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Broker {BrokerId} not found in cluster state")]
    private partial void LogBrokerNotFound(int brokerId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Connection to leader {LeaderId} failed on attempt {Attempt}, retrying")]
    private partial void LogConnectionRetry(int leaderId, int attempt);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to connect to leader {LeaderId} after retries")]
    private partial void LogConnectionFailed(int leaderId, Exception ex);
}

internal sealed class FetchState
{
    public required TopicPartition TopicPartition { get; init; }
    public int LeaderId { get; set; }
    public long FetchOffset { get; set; }
    public long LeaderHighWatermark { get; set; }
    public DateTimeOffset LastFetchTime { get; set; }
    public bool IsActive { get; set; }
}

// Internal types for inter-broker replication protocol
internal sealed class ReplicaFetchRequest
{
    public int ReplicaId { get; set; }
    public int MaxWaitMs { get; set; }
    public int MinBytes { get; set; }
    public int MaxBytes { get; set; }
    public byte IsolationLevel { get; set; }
    public List<TopicData> Topics { get; set; } = [];

    public sealed class TopicData
    {
        public required string Topic { get; set; }
        public List<PartitionData> Partitions { get; set; } = [];
    }

    public sealed class PartitionData
    {
        public int Partition { get; set; }
        public long FetchOffset { get; set; }

        /// <summary>The leader epoch of the follower's last record, -1 where it does not know.</summary>
        public int LastFetchedEpoch { get; set; } = -1;

        public int PartitionMaxBytes { get; set; }
    }
}

internal sealed class ReplicaFetchResponse : IDisposable
{
    private byte[]? _pooledBuffer;

    public int ThrottleTimeMs { get; set; }
    public List<TopicResponse> Topics { get; set; } = [];

    /// <summary>
    /// Take ownership of the pooled response body that the partition <see cref="PartitionResponse.RecordBatch"/>
    /// slices point into. It is returned to the pool on <see cref="Dispose"/> — i.e. only after the caller
    /// has finished appending the fetched batches, so the slices stay valid for the whole append.
    /// </summary>
    public void AttachPooledBuffer(byte[] buffer) => _pooledBuffer = buffer;

    public void Dispose()
    {
        var buffer = _pooledBuffer;
        _pooledBuffer = null;
        if (buffer is not null)
            ArrayPool<byte>.Shared.Return(buffer);
    }

    public sealed class TopicResponse
    {
        public required string Topic { get; set; }
        public List<PartitionResponse> Partitions { get; set; } = [];
    }

    public sealed class PartitionResponse
    {
        public int Partition { get; set; }
        public short ErrorCode { get; set; }
        public long HighWatermark { get; set; }

        /// <summary>Where this broker's log parts from the leader's, null where it does not.</summary>
        public EpochEnd? Diverging { get; set; }

        public long LogStartOffset { get; set; }
        public ReadOnlyMemory<byte> RecordBatch { get; set; }
    }
}

/// <summary>
/// Connection to a leader broker for fetching data. Rides on top of
/// <see cref="IPeerTransport"/> so TCP / QUIC / future transports can be
/// selected via configuration.
/// </summary>
internal sealed class LeaderConnection : IAsyncDisposable
{
    /// <summary>Upper bound on a fetch response body, mirroring the leader's own frame cap.</summary>
    private const int MaxResponseBytes = 100 * 1024 * 1024;

    private readonly BrokerNode _broker;
    private readonly IPeerTransport _peerTransport;
    private readonly ILogger _logger;
    // Reused per connection: AcquireStreamAsync serializes reads, so exactly one fetch response is
    // being read at a time and the 4-byte size prefix never needs a fresh allocation.
    private readonly byte[] _sizeBuffer = new byte[4];
    private IPeerConnection? _connection;
    private int _correlationId;

    public bool IsConnected => _connection?.IsConnected == true;

    public LeaderConnection(BrokerNode broker, IPeerTransport peerTransport, ILogger logger)
    {
        _broker = broker;
        _peerTransport = peerTransport;
        _logger = logger;
    }

    public async Task ConnectAsync(CancellationToken ct)
    {
        _connection = await _peerTransport.ConnectAsync(_broker.Host, _broker.ReplicationPort, ct);
    }

    public async Task<ReplicaFetchResponse> SendFetchRequestAsync(ReplicaFetchRequest request, CancellationToken ct)
    {
        if (_connection == null)
            throw new InvalidOperationException("Not connected");

        await using var lease = await _connection.AcquireStreamAsync(ct);
        var correlationId = Interlocked.Increment(ref _correlationId);

        var (requestBuffer, requestLength) = SerializeFetchRequest(request, correlationId);
        await lease.Stream.WriteAsync(requestBuffer.AsMemory(0, requestLength), ct);
        await lease.Stream.FlushAsync(ct);
        // Return the pooled request buffer ONLY after a fully successful write+flush; on cancel/fault the
        // throw skips this and the rent drops to GC (same reasoning as the leader's WriteResponseAsync —
        // a canceled-but-still-draining send may pin the buffer, so a finally-return could hand it to the
        // next renter mid-send and corrupt the wire).
        ArrayPool<byte>.Shared.Return(requestBuffer);

        var (body, length) = await ReadResponseAsync(lease.Stream, ct);
        ReplicaFetchResponse response;
        try
        {
            response = ParseFetchResponse(body, length, correlationId);
        }
        catch
        {
            // Parse threw before the response could take ownership of the pooled body — return it here
            // so the rent is not leaked.
            ArrayPool<byte>.Shared.Return(body);
            throw;
        }

        // Ownership transfers to the response: each partition's records are now a slice INTO this pooled
        // body, so the buffer must stay alive until the response is disposed — which the caller does only
        // after the fetched batches have been appended.
        response.AttachPooledBuffer(body);
        return response;
    }

    // Fixed fetch-REQUEST body bytes, excluding the 4-byte size prefix and the variable topic section:
    // header (apiKey 2 + apiVer 2 + corrId 4 + clientId 2 + replicaId 4 + maxWait 4 + minBytes 4 +
    // maxBytes 4 + isolation 1 + sessionId 4 + sessionEpoch 4 + topicCount 4 = 39) + trailer
    // (forgottenTopics 4 + rackId 2 = 6).
    private const int FetchRequestFixedBytes = 39 + 6;
    // Per-partition fetch-REQUEST width: partition 4 + currentLeaderEpoch 4 + fetchOffset 8 +
    // logStartOffset 8 + partitionMaxBytes 4. (Distinct from the response's FetchPartitionFixedBytes.)
    private const int FetchRequestPartitionBytes = 4 + 4 + 8 + 8 + 4;

    /// <summary>
    /// Two-pass exact-size serialization of a fetch request into a pooled buffer — replaces the old
    /// MemoryStream + per-topic GetBytes + ToArray path. Pass 1 computes the exact size; pass 2 writes
    /// big-endian directly via <see cref="BinaryPrimitives"/>. The returned buffer is rented from
    /// <see cref="ArrayPool{T}"/> and may be larger than <c>TotalLength</c>; the caller sends exactly
    /// <c>TotalLength</c> bytes and returns the buffer to the pool after a successful send. Wire bytes are
    /// byte-identical to the previous BinaryWriter path on a little-endian host.
    /// <c>static</c> + no instance state so the round-trip test can reach it (InternalsVisibleTo).
    /// </summary>
    internal static (byte[] Buffer, int TotalLength) SerializeFetchRequest(ReplicaFetchRequest request, int correlationId)
    {
        // Pass 1 — exact body size (excludes the 4-byte size prefix).
        var size = FetchRequestFixedBytes;
        foreach (var topic in request.Topics)
            size += 2 + System.Text.Encoding.UTF8.GetByteCount(topic.Topic) + 4
                  + FetchRequestPartitionBytes * topic.Partitions.Count;

        var total = 4 + size;
        var buffer = ArrayPool<byte>.Shared.Rent(total);
        var span = buffer.AsSpan();
        var o = 0;

        // Pass 2 — write into the exact-size frame.
        BinaryPrimitives.WriteInt32BigEndian(span[o..], size); o += 4;             // size prefix
        BinaryPrimitives.WriteInt16BigEndian(span[o..], 1); o += 2;                // api key (Fetch)
        BinaryPrimitives.WriteInt16BigEndian(span[o..], 11); o += 2;               // api version
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId); o += 4;
        BinaryPrimitives.WriteInt16BigEndian(span[o..], -1); o += 2;               // client id (null string)
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.ReplicaId); o += 4;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.MaxWaitMs); o += 4;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.MinBytes); o += 4;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.MaxBytes); o += 4;
        span[o] = request.IsolationLevel; o += 1;                                  // isolation level (raw byte)
        BinaryPrimitives.WriteInt32BigEndian(span[o..], 0); o += 4;                // session id
        BinaryPrimitives.WriteInt32BigEndian(span[o..], -1); o += 4;               // session epoch
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.Topics.Count); o += 4;

        foreach (var topic in request.Topics)
        {
            var nameLen = System.Text.Encoding.UTF8.GetByteCount(topic.Topic);
            BinaryPrimitives.WriteInt16BigEndian(span[o..], (short)nameLen); o += 2;
            System.Text.Encoding.UTF8.GetBytes(topic.Topic, span.Slice(o, nameLen)); o += nameLen;
            BinaryPrimitives.WriteInt32BigEndian(span[o..], topic.Partitions.Count); o += 4;
            foreach (var partition in topic.Partitions)
            {
                BinaryPrimitives.WriteInt32BigEndian(span[o..], partition.Partition); o += 4;
                BinaryPrimitives.WriteInt32BigEndian(span[o..], partition.LastFetchedEpoch); o += 4; // in the leader epoch's place
                BinaryPrimitives.WriteInt64BigEndian(span[o..], partition.FetchOffset); o += 8;
                BinaryPrimitives.WriteInt64BigEndian(span[o..], -1L); o += 8;        // log start offset
                BinaryPrimitives.WriteInt32BigEndian(span[o..], partition.PartitionMaxBytes); o += 4;
            }
        }

        BinaryPrimitives.WriteInt32BigEndian(span[o..], 0); o += 4;                // forgotten topics
        BinaryPrimitives.WriteInt16BigEndian(span[o..], -1); o += 2;               // rack id

        System.Diagnostics.Debug.Assert(o == total, "fetch-request pass-1 size disagrees with pass-2 writes");
        return (buffer, o);
    }

    private async Task<(byte[] Buffer, int Length)> ReadResponseAsync(Stream stream, CancellationToken ct)
    {
        await stream.ReadExactlyAsync(_sizeBuffer, ct);
        var size = BinaryPrimitives.ReadInt32BigEndian(_sizeBuffer);
        if (size <= 0 || size > MaxResponseBytes)
            throw new InvalidDataException($"Replication fetch response size {size} is out of range (0, {MaxResponseBytes}].");

        // Rent the body instead of allocating it: for a real fetch this is routinely >=1MB (an LOH
        // allocation per RPC). The rent may be larger than `size`; the caller parses exactly `size`
        // bytes and returns the buffer to the pool once parsing completes.
        var body = ArrayPool<byte>.Shared.Rent(size);
        await stream.ReadExactlyAsync(body.AsMemory(0, size), ct);

        return (body, size);
    }

    private ReplicaFetchResponse ParseFetchResponse(byte[] data, int length, int correlationId)
    {
        var response = new ReplicaFetchResponse { Topics = [] };
        var offset = 0;

        // The answer to this very request (#283). One that belongs to another is a stream out of step, and its records
        // are of other offsets than the ones asked for: the connection is given up with the error.
        var answered = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        if (answered != correlationId)
            throw new InvalidDataException($"Replication fetch response answers request {answered} where {correlationId} was asked.");
        offset += 4;

        // Throttle time
        response.ThrottleTimeMs = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Error code
        _ = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
        offset += 2;

        // Session ID
        _ = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Topics array
        var topicCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        for (int i = 0; i < topicCount; i++)
        {
            var topicResponse = new ReplicaFetchResponse.TopicResponse { Topic = "", Partitions = [] };

            // Topic name
            var topicLen = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
            offset += 2;
            topicResponse.Topic = System.Text.Encoding.UTF8.GetString(data, offset, topicLen);
            offset += topicLen;

            // Partitions
            var partitionCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;

            for (int j = 0; j < partitionCount; j++)
            {
                var partitionResponse = new ReplicaFetchResponse.PartitionResponse();

                partitionResponse.Partition = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                partitionResponse.ErrorCode = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
                offset += 2;

                partitionResponse.HighWatermark = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;

                // The last stable offset, which a follower has no use for: where its log parts from the leader's.
                var divergesAt = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;

                partitionResponse.LogStartOffset = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;

                // Aborted transactions
                var abortedCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;
                // Skipped; -1 where there is no list, as Kafka answers a fetch that reads uncommitted.
                offset += Math.Max(0, abortedCount) * 16;

                // Preferred read replica, which goes with the last stable offset
                var divergingEpoch = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                if (divergesAt >= 0 && divergingEpoch >= 0)
                    partitionResponse.Diverging = new EpochEnd(divergingEpoch, divergesAt);
                offset += 4;

                // Record batch
                var recordsLen = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                if (recordsLen > 0)
                {
                    // Bound the record slice against the actual response length: the body is now a
                    // (possibly larger) pooled rent, so a malformed over-claim must not read past the
                    // real bytes into the rented tail.
                    if (recordsLen > length - offset)
                        throw new InvalidDataException($"Replication fetch response truncated: record batch of {recordsLen} bytes exceeds the {length}-byte body at offset {offset}.");
                    // Slice into the pooled body — no copy. The body outlives parsing (returned to the
                    // pool only when the response is disposed, after the batches are appended).
                    partitionResponse.RecordBatch = new ReadOnlyMemory<byte>(data, offset, recordsLen);
                    offset += recordsLen;
                }
                else
                {
                    partitionResponse.RecordBatch = ReadOnlyMemory<byte>.Empty;
                }

                topicResponse.Partitions.Add(partitionResponse);
            }

            response.Topics.Add(topicResponse);
        }

        return response;
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.DisposeAsync();
            _connection = null;
        }
    }
}
