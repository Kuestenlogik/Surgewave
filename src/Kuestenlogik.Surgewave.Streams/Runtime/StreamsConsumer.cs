using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Streams.ExceptionHandling;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Streams.Runtime;

/// <summary>
/// Kafka consumer wrapper for Streams processing.
/// Manages subscription, polling, and offset tracking for stream tasks.
///
/// Connects lazily to the broker configured in <see cref="StreamsConfig.BootstrapServers"/>
/// via the Surgewave native protocol on the first <see cref="PollAsync"/>. The instances of an
/// application form the consumer group named after <see cref="StreamsConfig.ApplicationId"/>, which
/// shares the partitions of the subscribed topics out to them and holds their offsets. When an
/// instance comes or goes, only the partitions that change hands are revoked and assigned.
///
/// When <see cref="SimulateAssignment"/> is used (testing/standalone mode) no broker
/// connection is established and the consumer behaves purely in-memory.
/// </summary>
internal sealed class StreamsConsumer : IDisposable
{
    private const int DefaultFetchMaxBytes = 1024 * 1024;

    // How long the group waits in a rebalance for an instance that is still processing, as Kafka's consumer has it.
    private const int RebalanceTimeoutMs = 300_000;

    // How long the last commit and the goodbye to the group may hold up a close.
    private static readonly TimeSpan FarewellLimit = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan InitialReconnectBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxReconnectBackoff = TimeSpan.FromSeconds(30);

    private readonly StreamsConfig _config;
    private readonly ILogger _logger;
    private readonly List<string> _subscribedTopics = [];
    private readonly ConcurrentDictionary<TopicPartition, long> _currentOffsets = new();
    private readonly ConcurrentDictionary<TopicPartition, long> _committedOffsets = new();
    private readonly ConcurrentDictionary<TopicPartition, long> _highWatermarks = new();
    private readonly ConcurrentDictionary<TopicPartition, byte> _pausedPartitions = new();

    // Up to where records have been processed, which is what is committed; _currentOffsets is up to where they have
    // been fetched.
    private readonly ConcurrentDictionary<TopicPartition, long> _processedOffsets = new();

    // Offsets behind the last record of a fetch that belong to no record, such as those of transaction markers: once
    // the records before From have been processed, everything before To has.
    private readonly Dictionary<TopicPartition, (long From, long To)> _gaps = [];

    private readonly ConsumerGroupMembership _group;

    // The join in progress. It goes on when the poll that began it runs into its timeout: it takes as long as the
    // slowest instance.
    private Task<List<(string Topic, int Partition)>>? _joining;
    private bool _joined;
    private readonly CancellationTokenSource _disposing = new();
    private long _lastCommitTick = Environment.TickCount64;
    private volatile bool _commitRequested;
    private readonly object _clientLock = new();

    private SurgewaveNativeClient? _client;
    private long _nextConnectAttemptTick;
    private TimeSpan _reconnectBackoff = InitialReconnectBackoff;
    private bool _connectFailureLogged;
    private bool _simulatedMode;
    private volatile bool _disposed;

    public event Action<IEnumerable<TopicPartition>>? PartitionsAssigned;
    public event Action<IEnumerable<TopicPartition>>? PartitionsRevoked;

    /// <summary>
    /// Awaited before offsets are committed on behalf of a rebalance or the commit interval: has the records that
    /// <see cref="PollAsync"/> handed out finished, and what they changed in the state stores flushed.
    /// </summary>
    public Func<CancellationToken, Task>? FinishProcessing { get; set; }

    /// <summary>
    /// Awaited after partitions have been assigned, before their first record is handed out: has the state stores
    /// restored from their changelogs.
    /// </summary>
    public Func<SurgewaveNativeClient, IReadOnlyList<TopicPartition>, CancellationToken, Task>? RestoreState { get; set; }

    /// <summary>
    /// Where the application writes. Offsets are committed after the records that came of the input, or together with
    /// them.
    /// </summary>
    public IStreamsOutput? Output { get; set; }

    private bool IsTransactional => Output is { IsTransactional: true };

    public IReadOnlyList<TopicPartition> Assignment => _currentOffsets.Keys.ToList();

    public StreamsConsumer(StreamsConfig config, ILogger logger)
    {
        _config = config;
        _logger = logger;
        _group = new ConsumerGroupMembership(
            () => _client ?? throw new InvalidOperationException("Not connected"),
            config.ApplicationId, $"{config.ApplicationId}-streams",
            config.SessionTimeoutMs, RebalanceTimeoutMs, config.HeartbeatIntervalMs,
            new StreamsAssignor().Assign);
    }

    /// <summary>
    /// Subscribes to a list of topics.
    /// </summary>
    public void Subscribe(IEnumerable<string> topics)
    {
        _subscribedTopics.Clear();
        _subscribedTopics.AddRange(topics);
        _joined = false;
        _logger.LogInformation("Subscribed to topics: {Topics}", string.Join(", ", _subscribedTopics));
    }

    /// <summary>
    /// Polls for new records from all assigned (non-paused) partitions starting at the
    /// current offsets. Respects <paramref name="timeout"/>: if no records are available,
    /// the call waits out the remaining budget instead of busy-looping.
    /// </summary>
    public async Task<IReadOnlyList<ConsumerRecord>> PollAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;

        var client = _disposed || _simulatedMode
            ? null
            : await EnsureClientAsync(cancellationToken).ConfigureAwait(false);

        if (client == null)
        {
            // Test/standalone mode or broker (still) unreachable: behave like the
            // previous in-memory implementation — wait out the poll timeout.
            await Task.Delay(timeout, cancellationToken).ConfigureAwait(false);
            return [];
        }

        await MaybeCommitAsync(cancellationToken).ConfigureAwait(false);

        var records = await EnsureAssignedAsync(client, deadline, cancellationToken).ConfigureAwait(false)
            ? await FetchAssignedAsync(client, deadline, cancellationToken).ConfigureAwait(false)
            : [];

        if (records.Count == 0)
        {
            var remainingMs = deadline - Environment.TickCount64;
            if (remainingMs > 0)
                await Task.Delay((int)Math.Min(remainingMs, int.MaxValue), cancellationToken).ConfigureAwait(false);
        }

        return records;
    }

    /// <summary>
    /// Seeks to a specific offset.
    /// </summary>
    public void Seek(TopicPartition partition, long offset)
    {
        _currentOffsets[partition] = offset;
        _processedOffsets[partition] = offset;
        _logger.LogDebug("Seeking {Topic}-{Partition} to offset {Offset}",
            partition.Topic, partition.Partition, offset);
    }

    /// <summary>
    /// Gets the current position for a partition.
    /// </summary>
    public long Position(TopicPartition partition)
    {
        return _currentOffsets.GetValueOrDefault(partition, 0);
    }

    /// <summary>
    /// Commits offsets synchronously. With transactions, they are committed by the next poll: what is being processed
    /// belongs to the transaction as well.
    /// </summary>
    public void CommitSync()
    {
        if (IsTransactional && !_simulatedMode)
        {
            _commitRequested = true;
            return;
        }

        CommitAsync().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Notes that every record before <paramref name="nextOffset"/> has been processed.
    /// </summary>
    public void MarkProcessed(TopicPartition partition, long nextOffset)
    {
        lock (_gaps)
        {
            if (_gaps.TryGetValue(partition, out var gap) && nextOffset >= gap.From)
            {
                nextOffset = Math.Max(nextOffset, gap.To);
                _gaps.Remove(partition);
            }

            // Not for a partition that has been revoked in the meantime.
            if (_processedOffsets.TryGetValue(partition, out var processed))
                _processedOffsets.TryUpdate(partition, nextOffset, processed);
        }
    }

    private void SkipGap(TopicPartition partition, long from, long to)
    {
        if (to <= from)
            return;
        lock (_gaps)
        {
            if (_processedOffsets.TryGetValue(partition, out var processed) && processed >= from)
                _processedOffsets[partition] = to;
            else
                _gaps[partition] = _gaps.TryGetValue(partition, out var gap) && gap.To == from ? (gap.From, to) : (from, to);
        }
    }

    private async Task MaybeCommitAsync(CancellationToken cancellationToken)
    {
        if (!_commitRequested && Environment.TickCount64 - _lastCommitTick < _config.CommitIntervalMs)
            return;
        _commitRequested = false;
        _lastCommitTick = Environment.TickCount64;

        if (FinishProcessing is not null)
            await FinishProcessing(cancellationToken).ConfigureAwait(false);

        try
        {
            await CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsTransactional && ex is not (OperationCanceledException or ProductionException))
        {
            await StartOverAsync(ex, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or ProductionException))
        {
            // Logged. What is not committed now is the next time, or is processed again.
        }
    }

    /// <summary>
    /// Writes what the application has produced.
    /// </summary>
    /// <returns>
    /// False if a transaction failed: the partitions have been given up, and are read again from the last commit.
    /// </returns>
    public async Task<bool> WriteOutputAsync(CancellationToken cancellationToken)
    {
        if (Output is null || _simulatedMode)
            return true;

        try
        {
            await Output.FlushAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (IsTransactional && ex is not (OperationCanceledException or ProductionException))
        {
            await StartOverAsync(ex, cancellationToken).ConfigureAwait(false);
            return false;
        }
    }

    // A transaction has failed: nothing since the last commit has happened, for the readers of the output. The state
    // stores know better, so they are given up with the partitions, and restored when those are assigned again.
    private async Task StartOverAsync(Exception reason, CancellationToken cancellationToken)
    {
        _logger.LogWarning(reason, "The transaction of {ApplicationId} failed; going on from the last commit", _config.ApplicationId);

        if (FinishProcessing is not null)
            await FinishProcessing(cancellationToken).ConfigureAwait(false);
        if (!_currentOffsets.IsEmpty)
            Revoke([.. _currentOffsets.Keys]);
        await Output!.AbortAsync(cancellationToken).ConfigureAwait(false);
        _joined = false;
        await Task.Delay(InitialReconnectBackoff, cancellationToken).ConfigureAwait(false);
    }

    private async Task CommitTransactionAsync(CancellationToken cancellationToken)
    {
        if (_group.Dropped)
            throw new InvalidOperationException($"The group {_config.ApplicationId} has given the partitions of this instance to others");

        var offsets = _processedOffsets
            .Where(p => !_committedOffsets.TryGetValue(p.Key, out var committed) || committed != p.Value)
            .ToDictionary(p => p.Key, p => p.Value);
        await Output!.FlushAsync(cancellationToken).ConfigureAwait(false);
        await Output.CommitTransactionAsync(offsets, _group.MemberId, _group.Generation, cancellationToken).ConfigureAwait(false);
        foreach (var (partition, offset) in offsets)
            _committedOffsets[partition] = offset;
    }

    /// <summary>
    /// Commits the offsets of what has been processed to the consumer group named after the ApplicationId.
    /// Without a broker connection (test mode) only the in-memory tracking is updated.
    /// </summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        var client = _simulatedMode ? null : _client;
        if (client != null && IsTransactional)
        {
            await CommitTransactionAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        // What came of these records is written first: a crash in between has them processed again, and not lost.
        var processed = _processedOffsets.ToArray();
        if (client != null && Output is not null)
            await Output.FlushAsync(cancellationToken).ConfigureAwait(false);

        var count = 0;
        foreach (var (partition, offset) in processed)
        {
            if (_committedOffsets.TryGetValue(partition, out var committed) && committed == offset)
                continue;

            if (client != null)
                await CommitAsync(client, partition, offset, cancellationToken).ConfigureAwait(false);

            _committedOffsets[partition] = offset;
            count++;
        }

        _logger.LogDebug("Committed offsets for {Count} partitions", count);
    }

    private async Task CommitAsync(
        SurgewaveNativeClient client, TopicPartition partition, long offset, CancellationToken cancellationToken)
    {
        try
        {
            await client.Groups.CommitOffsetAsync(
                _config.ApplicationId, _group.MemberId ?? "", _group.Generation,
                partition.Topic, partition.Partition, offset, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Failed to commit offset {Offset} for {Topic}-{Partition} to group {GroupId}",
                offset, partition.Topic, partition.Partition, _config.ApplicationId);
            if (ex is not (ProtocolException or SurgewaveProtocolException))
                HandleClientFailure(ex);
            throw;
        }
    }

    /// <summary>
    /// Commits specific offsets.
    /// </summary>
    public void Commit(IDictionary<TopicPartition, long> offsets)
    {
        var client = _simulatedMode ? null : _client;

        foreach (var (partition, offset) in offsets)
        {
            if (client != null)
                CommitAsync(client, partition, offset, CancellationToken.None).GetAwaiter().GetResult();

            _committedOffsets[partition] = offset;
            _currentOffsets[partition] = offset;
            _processedOffsets[partition] = offset;
        }
    }

    /// <summary>
    /// Gets committed offset for a partition.
    /// </summary>
    public long? Committed(TopicPartition partition)
    {
        return _committedOffsets.TryGetValue(partition, out var offset) ? offset : null;
    }

    /// <summary>
    /// Gets the high watermark for a partition.
    /// </summary>
    public long GetHighWatermark(TopicPartition partition)
    {
        return _highWatermarks.GetValueOrDefault(partition, 0);
    }

    /// <summary>
    /// Updates the high watermark for a partition.
    /// </summary>
    public void UpdateHighWatermark(TopicPartition partition, long highWatermark)
    {
        _highWatermarks[partition] = highWatermark;
    }

    /// <summary>
    /// Gets the end (high watermark) offset for a topic-partition.
    /// Uses the last fetch response if available, otherwise queries the broker.
    /// Returns 0 if not available (e.g. no broker connection).
    /// </summary>
    public long GetEndOffset(TopicPartition tp)
    {
        if (_highWatermarks.TryGetValue(tp, out var cached))
            return cached;

        var client = _simulatedMode ? null : _client;
        if (client != null)
        {
            try
            {
                var latest = client.Messaging.GetLatestOffsetAsync(tp.Topic, tp.Partition).GetAwaiter().GetResult();
                _highWatermarks[tp] = latest;
                return latest;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogDebug(ex, "Failed to query end offset for {Topic}-{Partition}", tp.Topic, tp.Partition);
            }
        }

        return 0;
    }

    /// <summary>
    /// Pauses consumption from specified partitions. Paused partitions are skipped during fetches.
    /// </summary>
    public void Pause(IEnumerable<TopicPartition> partitions)
    {
        var list = partitions.ToList();
        foreach (var partition in list)
        {
            _pausedPartitions[partition] = 0;
        }
        _logger.LogDebug("Pausing partitions: {Partitions}",
            string.Join(", ", list.Select(p => $"{p.Topic}-{p.Partition}")));
    }

    /// <summary>
    /// Resumes consumption from specified partitions.
    /// </summary>
    public void Resume(IEnumerable<TopicPartition> partitions)
    {
        var list = partitions.ToList();
        foreach (var partition in list)
        {
            _pausedPartitions.TryRemove(partition, out _);
        }
        _logger.LogDebug("Resuming partitions: {Partitions}",
            string.Join(", ", list.Select(p => $"{p.Topic}-{p.Partition}")));
    }

    /// <summary>
    /// Simulates a partition assignment (for testing/standalone mode).
    /// Switches the consumer into simulated mode: no broker connection or
    /// partition discovery will be attempted.
    /// </summary>
    public void SimulateAssignment(IEnumerable<TopicPartition> partitions)
    {
        _simulatedMode = true;

        var partitionList = partitions.ToList();
        foreach (var partition in partitionList)
        {
            _currentOffsets[partition] = 0;
            _processedOffsets[partition] = 0;
        }
        PartitionsAssigned?.Invoke(partitionList);
    }

    /// <summary>
    /// Simulates partition revocation (for testing/standalone mode).
    /// </summary>
    public void SimulateRevocation(IEnumerable<TopicPartition> partitions)
    {
        Revoke([.. partitions]);
    }

    private void Revoke(List<TopicPartition> partitions)
    {
        PartitionsRevoked?.Invoke(partitions);
        foreach (var partition in partitions)
        {
            _currentOffsets.TryRemove(partition, out _);
            _processedOffsets.TryRemove(partition, out _);
            _committedOffsets.TryRemove(partition, out _);
            _highWatermarks.TryRemove(partition, out _);
            lock (_gaps)
                _gaps.Remove(partition);
        }
    }

    /// <summary>
    /// Commits what has been processed, leaves the group, so that the other instances take the partitions over at once,
    /// and disposes the consumer.
    /// </summary>
    /// <param name="failed">
    /// Whether the application has failed in the middle of a record. A transaction is aborted then: part of what comes
    /// of the record is in it.
    /// </param>
    public async Task CloseAsync(bool failed = false)
    {
        if (_disposed)
            return;

        await _disposing.CancelAsync().ConfigureAwait(false);
        if (_joining is { } joining)
            await ((Task)joining).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await _group.DisposeAsync().ConfigureAwait(false);

        if (_client is { } client && !_simulatedMode)
        {
            // Without an answer the session runs out, and what is not committed is processed again.
            using var limit = new CancellationTokenSource(FarewellLimit);
            try
            {
                if (!_group.Dropped && !(failed && IsTransactional))
                    await CommitAsync(limit.Token).ConfigureAwait(false);
                await _group.LeaveAsync(client, limit.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "StreamsConsumer could not say goodbye to group {GroupId}", _config.ApplicationId);
            }

            // Nothing is left of the transaction after its commit.
            if (IsTransactional)
            {
                using var abortLimit = new CancellationTokenSource(FarewellLimit);
                await Output!.AbortAsync(abortLimit.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        Dispose();
    }

    public void Dispose()
    {
        SurgewaveNativeClient? client;
        lock (_clientLock)
        {
            if (_disposed)
                return;

            _disposed = true;
            client = _client;
            _client = null;
        }

        _disposing.Cancel();
        _group.DisposeAsync().AsTask().GetAwaiter().GetResult();

        if (client != null)
        {
            try
            {
                client.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Error disposing StreamsConsumer native client");
            }
        }

        _disposing.Dispose();
        _subscribedTopics.Clear();
        _currentOffsets.Clear();
        _processedOffsets.Clear();
        _committedOffsets.Clear();
        _highWatermarks.Clear();
        _pausedPartitions.Clear();
    }

    /// <summary>
    /// Lazily establishes the native client connection. Failures are logged honestly
    /// (first failure at Warning, retries at Debug) and retried with exponential backoff;
    /// while disconnected the consumer keeps functioning without records.
    /// </summary>
    private async Task<SurgewaveNativeClient?> EnsureClientAsync(CancellationToken cancellationToken)
    {
        var existing = _client;
        if (existing != null)
            return existing;

        if (_disposed || Environment.TickCount64 < Interlocked.Read(ref _nextConnectAttemptTick))
            return null;

        var candidate = new SurgewaveNativeClient(_config.BootstrapServers, SurgewaveTransportType.Auto) { Sasl = _config.Sasl };
        try
        {
            await candidate.ConnectAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            await candidate.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        catch (Exception ex)
        {
            await candidate.DisposeAsync().ConfigureAwait(false);
            Interlocked.Exchange(ref _nextConnectAttemptTick,
                Environment.TickCount64 + (long)_reconnectBackoff.TotalMilliseconds);

            if (!_connectFailureLogged)
            {
                _connectFailureLogged = true;
                _logger.LogWarning(ex,
                    "StreamsConsumer failed to connect to {BootstrapServers}; retrying with backoff (up to {MaxBackoff})",
                    _config.BootstrapServers, MaxReconnectBackoff);
            }
            else
            {
                _logger.LogDebug(ex, "StreamsConsumer reconnect to {BootstrapServers} failed",
                    _config.BootstrapServers);
            }

            _reconnectBackoff = TimeSpan.FromMilliseconds(Math.Min(
                _reconnectBackoff.TotalMilliseconds * 2, MaxReconnectBackoff.TotalMilliseconds));
            return null;
        }

        lock (_clientLock)
        {
            if (_disposed)
            {
                candidate.DisposeAsync().AsTask().GetAwaiter().GetResult();
                return null;
            }
            _client = candidate;
        }

        _connectFailureLogged = false;
        _reconnectBackoff = InitialReconnectBackoff;
        _logger.LogInformation("StreamsConsumer connected to {BootstrapServers} (native protocol)",
            _config.BootstrapServers);
        return candidate;
    }

    /// <summary>
    /// Sees to it that this instance has the partitions the group gives it, and says whether it has: false while the
    /// group rebalances, or the broker cannot be reached.
    /// </summary>
    private async Task<bool> EnsureAssignedAsync(SurgewaveNativeClient client, long deadline, CancellationToken cancellationToken)
    {
        if (_subscribedTopics.Count == 0 || (_joining is null && _joined && !_group.RejoinDue))
            return true;

        try
        {
            if (_joining is null)
            {
                await PrepareToRejoinAsync(cancellationToken).ConfigureAwait(false);
                _joining = JoinAsync(client, [.. _subscribedTopics], _disposing.Token);
            }

            var joining = _joining;
            var remaining = TimeSpan.FromMilliseconds(Math.Max(0, deadline - Environment.TickCount64));
            List<(string Topic, int Partition)> partitions;
            try
            {
                partitions = await joining.WaitAsync(remaining, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException) when (!joining.IsFaulted)
            {
                return false;
            }
            finally
            {
                if (joining.IsCompleted)
                    _joining = null;
            }

            await TakeOverAsync(client, [.. partitions.Select(p => new TopicPartition(p.Topic, p.Partition))], cancellationToken)
                .ConfigureAwait(false);
            _joined = true;
            return true;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not ProductionException)
        {
            _joined = false;
            HandleClientFailure(ex);
            return false;
        }
    }

    // Whoever gets a partition of this instance goes on where it stopped.
    private async Task PrepareToRejoinAsync(CancellationToken cancellationToken)
    {
        if (_currentOffsets.IsEmpty)
            return;

        if (FinishProcessing is not null)
            await FinishProcessing(cancellationToken).ConfigureAwait(false);

        if (_group.Dropped)
        {
            // The others have taken the partitions over, and may be ahead by now.
            Revoke([.. _currentOffsets.Keys]);
            if (IsTransactional)
                await Output!.AbortAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsTransactional && ex is not (OperationCanceledException or ProductionException))
        {
            await StartOverAsync(ex, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<List<(string Topic, int Partition)>> JoinAsync(
        SurgewaveNativeClient client, List<string> topics, CancellationToken cancellationToken)
    {
        // Trigger broker-side auto-creation for topics that don't exist yet
        // (same mechanism as SurgewaveConsumer: ListOffsets auto-creates).
        foreach (var topic in topics)
        {
            try
            {
                await client.Messaging.GetEarliestOffsetAsync(topic, 0, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is ProtocolException or SurgewaveProtocolException)
            {
                // Auto-creation disabled; the topic may appear later, and the group is joined again then.
            }
        }

        return await _group.JoinAsync(client, topics, cancellationToken).ConfigureAwait(false);
    }

    private async Task TakeOverAsync(SurgewaveNativeClient client, HashSet<TopicPartition> partitions, CancellationToken cancellationToken)
    {
        var assigned = new List<(TopicPartition Partition, long Offset)>();
        foreach (var partition in partitions.Where(p => !_currentOffsets.ContainsKey(p)))
            assigned.Add((partition, await ResolveStartOffsetAsync(client, partition, cancellationToken).ConfigureAwait(false)));

        var revoked = _currentOffsets.Keys.Where(p => !partitions.Contains(p)).ToList();
        if (revoked.Count > 0)
            Revoke(revoked);

        foreach (var (partition, offset) in assigned)
        {
            _currentOffsets[partition] = offset;
            _processedOffsets[partition] = offset;
        }

        _logger.LogInformation(
            "Group {GroupId} generation {Generation}: {Count} partition(s), {Assigned} new, {Revoked} given up",
            _config.ApplicationId, _group.Generation, partitions.Count, assigned.Count, revoked.Count);

        if (assigned.Count == 0)
            return;

        var added = assigned.ConvertAll(a => a.Partition);
        PartitionsAssigned?.Invoke(added);
        if (RestoreState is null)
            return;
        try
        {
            await RestoreState(client, added, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Revoke(added); // or they would count as restored the next time
            throw;
        }
    }

    /// <summary>
    /// Determines the start offset for a newly assigned partition: the group's committed
    /// offset if valid, otherwise the AutoOffsetReset position.
    /// </summary>
    private async Task<long> ResolveStartOffsetAsync(
        SurgewaveNativeClient client,
        TopicPartition tp,
        CancellationToken cancellationToken)
    {
        // No answer is not the answer that there is none: the partition would be read from its beginning, or its end.
        var committed = await client.Groups.FetchStableOffsetAsync(
            _config.ApplicationId, tp.Topic, tp.Partition, cancellationToken).ConfigureAwait(false);

        if (committed >= 0)
        {
            // Guard against stale committed offsets beyond the current log end
            // (mirrors SurgewaveConsumer's out-of-range handling).
            var latest = await client.Messaging.GetLatestOffsetAsync(tp.Topic, tp.Partition, cancellationToken).ConfigureAwait(false);
            if (committed <= latest)
            {
                _committedOffsets[tp] = committed;
                _logger.LogDebug("Resuming {Topic}-{Partition} from committed offset {Offset}",
                    tp.Topic, tp.Partition, committed);
                return committed;
            }

            _logger.LogWarning(
                "Committed offset {Committed} for {Topic}-{Partition} is beyond log end {Latest}; applying AutoOffsetReset={Reset}",
                committed, tp.Topic, tp.Partition, latest, _config.AutoOffsetReset);
        }

        return string.Equals(_config.AutoOffsetReset, "latest", StringComparison.OrdinalIgnoreCase)
            ? await client.Messaging.GetLatestOffsetAsync(tp.Topic, tp.Partition, cancellationToken).ConfigureAwait(false)
            : await client.Messaging.GetEarliestOffsetAsync(tp.Topic, tp.Partition, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Fetches records for all assigned, non-paused partitions starting at the current
    /// offsets, advances the offsets, and updates the high watermarks.
    /// </summary>
    private async Task<List<ConsumerRecord>> FetchAssignedAsync(
        SurgewaveNativeClient client,
        long deadline,
        CancellationToken cancellationToken)
    {
        var records = new List<ConsumerRecord>();

        var active = new List<TopicPartition>();
        foreach (var tp in _currentOffsets.Keys)
        {
            if (!_pausedPartitions.ContainsKey(tp))
                active.Add(tp);
        }

        if (active.Count == 0)
            return records;

        foreach (var tp in active)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!_currentOffsets.TryGetValue(tp, out var fetchOffset) || fetchOffset < 0)
                continue; // revoked meanwhile or position not resolved

            // Single partition: long-poll with the remaining budget for low latency.
            // Multiple partitions: sweep without waiting so no partition is starved;
            // the caller waits out the remaining timeout when nothing was fetched.
            var maxWaitMs = 0;
            if (active.Count == 1)
            {
                var remaining = deadline - Environment.TickCount64;
                maxWaitMs = (int)Math.Clamp(remaining, 0, int.MaxValue);
            }

            try
            {
                var result = await client.Messaging.ReceiveAsync(
                    tp.Topic, tp.Partition, fetchOffset,
                    DefaultFetchMaxBytes, maxWaitMs,
                    IsTransactional ? IsolationLevel.ReadCommitted : IsolationLevel.ReadUncommitted,
                    cancellationToken).ConfigureAwait(false);

                _highWatermarks[tp] = result.HighWatermark;

                if (result.Messages.Count == 0)
                {
                    if (result.NextOffset > fetchOffset)
                    {
                        SkipGap(tp, fetchOffset, result.NextOffset);
                        _currentOffsets[tp] = result.NextOffset;
                    }
                    else if (result.HighWatermark > fetchOffset)
                    {
                        // Requested range may have been deleted by retention:
                        // advance to the log start if it moved past our position.
                        var logStart = await client.Messaging.GetEarliestOffsetAsync(
                            tp.Topic, tp.Partition, cancellationToken).ConfigureAwait(false);
                        if (logStart > fetchOffset)
                        {
                            _logger.LogWarning(
                                "Offset {Offset} for {Topic}-{Partition} is below log start {LogStart}; advancing",
                                fetchOffset, tp.Topic, tp.Partition, logStart);
                            SkipGap(tp, fetchOffset, logStart);
                            _currentOffsets[tp] = logStart;
                        }
                    }
                    continue;
                }

                var nextOffset = fetchOffset;
                foreach (var msg in result.Messages)
                {
                    // The broker may return a batch starting before the requested offset.
                    if (msg.Offset < fetchOffset)
                        continue;

                    records.Add(new ConsumerRecord(
                        tp.Topic, tp.Partition, msg.Offset, msg.Timestamp, msg.Key ?? [], msg.Value));
                    nextOffset = msg.Offset + 1;
                }

                if (result.NextOffset > nextOffset)
                {
                    SkipGap(tp, nextOffset, result.NextOffset);
                    nextOffset = result.NextOffset;
                }

                if (nextOffset > fetchOffset)
                    _currentOffsets[tp] = nextOffset;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (ProtocolException ex)
            {
                // Partition-level broker error (e.g. topic deleted) — log and keep polling others.
                _logger.LogDebug(ex, "Fetch failed for {Topic}-{Partition}: {Error}",
                    tp.Topic, tp.Partition, ex.ErrorCode);
            }
            catch (Exception ex)
            {
                HandleClientFailure(ex);
                break;
            }
        }

        return records;
    }

    /// <summary>
    /// Drops the current client after a connection-level failure so the next poll
    /// reconnects with backoff.
    /// </summary>
    private void HandleClientFailure(Exception ex)
    {
        SurgewaveNativeClient? client;
        lock (_clientLock)
        {
            client = _client;
            _client = null;
        }

        Interlocked.Exchange(ref _nextConnectAttemptTick,
            Environment.TickCount64 + (long)_reconnectBackoff.TotalMilliseconds);

        if (client != null)
        {
            _logger.LogWarning(ex, "StreamsConsumer lost connection to {BootstrapServers}; reconnecting with backoff",
                _config.BootstrapServers);
            try
            {
                client.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            catch
            {
                // Best effort — connection is already broken.
            }
        }
    }
}

/// <summary>
/// Represents a consumed record.
/// </summary>
public readonly record struct ConsumerRecord(
    string Topic,
    int Partition,
    long Offset,
    long Timestamp,
    byte[] Key,
    byte[] Value);
