using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// The cluster links of a broker (#7): those of its configuration, and those made at runtime, which every broker of the
/// cluster has and has again after a restart. For each it finds the topics to mirror and keeps the mirrors up to date.
/// </summary>
public sealed partial class ClusterLinkManager : IAsyncDisposable
{
    // How soon a broker takes note of a link that was made, paused or removed at another one.
    private static readonly TimeSpan StoreInterval = TimeSpan.FromSeconds(1);

    private readonly LogManager _logManager;
    private readonly IPeerTransport _peerTransport;
    private readonly IClusteringMetrics? _metrics;
    private readonly ILogger _logger;
    private readonly ClusterLinkBroker _broker;
    private readonly ClusterLinkStore _store;
    private readonly GeoReplicationMetrics _geoMetrics = new();

    private readonly ConcurrentDictionary<string, RunningLink> _links = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _changing = new(1, 1);
    private readonly CancellationTokenSource _stop = new();
    private Dictionary<string, ClusterLinkConfig> _configured = new(StringComparer.Ordinal);
    private Task? _following;
    private int _disposed;

    /// <param name="logManager">The topics of the broker.</param>
    /// <param name="peerTransport">What the links connect over.</param>
    /// <param name="metrics">The broker's replication metrics.</param>
    /// <param name="logger">The log.</param>
    /// <param name="broker">What the links need to know of the broker and its cluster.</param>
    public ClusterLinkManager(
        LogManager logManager, IPeerTransport peerTransport, IClusteringMetrics? metrics, ILogger logger, ClusterLinkBroker? broker = null)
    {
        _logManager = logManager;
        _peerTransport = peerTransport;
        _metrics = metrics;
        _logger = logger;
        _broker = broker ?? new ClusterLinkBroker();
        _store = new ClusterLinkStore(logManager);
        MirrorTopicManager = new MirrorTopicManager(logManager, logger);
    }

    /// <summary>The mirror topics.</summary>
    public MirrorTopicManager MirrorTopicManager { get; }

    /// <summary>
    /// Starts the links of the broker's configuration and those made at runtime. It waits for no remote cluster: a
    /// link that does not reach its own says so and goes on trying.
    /// </summary>
    public async Task StartAsync(ClusterLinkConfig[] configs, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(configs);
        _configured = configs.ToDictionary(c => c.LinkId, StringComparer.Ordinal);
        await ReconcileAsync(ct).ConfigureAwait(false);
        _following = Task.Run(() => FollowStoreAsync(_stop.Token), CancellationToken.None);
        LogManagerStarted(_links.Count);
    }

    private async Task FollowStoreAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(StoreInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    await ReconcileAsync(ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    LogStoreNotFollowed(ex);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The broker stops.
        }
    }

    // Has exactly the links run that there are now.
    private async Task ReconcileAsync(CancellationToken ct)
    {
        await _changing.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            var stored = _store.Read();
            var wanted = new Dictionary<string, (ClusterLinkConfig Config, bool Paused)>(StringComparer.Ordinal);
            foreach (var (id, link) in stored)
            {
                if (link.Config is not null)
                    wanted[id] = (link.Config, link.Paused);
            }
            foreach (var (id, config) in _configured)
                wanted[id] = (config, stored.GetValueOrDefault(id)?.Paused == true);

            foreach (var (id, running) in _links)
            {
                if (wanted.TryGetValue(id, out var link) && SameSetup(running.Link.Config, link.Config))
                    continue;
                _links.TryRemove(id, out _);
                await running.DisposeAsync().ConfigureAwait(false);
                LogLinkRemoved(LogSanitizer.Sanitize(id));
            }

            foreach (var (id, (config, paused)) in wanted)
            {
                if (!_links.TryGetValue(id, out var running))
                {
                    running = new RunningLink(this, config);
                    if (paused)
                        running.Link.Pause();
                    _links[id] = running;
                    running.Start();
                    LogLinkStarted(LogSanitizer.Sanitize(id), LogSanitizer.Sanitize(config.RemoteBootstrapServers));
                }
                else if (paused != (running.Link.State == ClusterLinkState.Paused))
                {
                    if (paused)
                        running.Link.Pause();
                    else
                        running.Link.Resume();
                }
            }
        }
        finally
        {
            _changing.Release();
        }
    }

    // A link that is removed and made anew at another broker between two looks may lead elsewhere.
    private static bool SameSetup(ClusterLinkConfig a, ClusterLinkConfig b)
        => ReferenceEquals(a, b) || Text(a) == Text(b);

    private static string Text(ClusterLinkConfig config)
        => System.Text.Json.JsonSerializer.Serialize(new StoredClusterLink(config, false), ClusteringJsonContext.Default.StoredClusterLink);

    /// <summary>
    /// Makes a link, for every broker of the cluster, and waits for its first word of the remote cluster. A link that
    /// does not reach it is made all the same: its state says so.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is a link of that id.</exception>
    /// <exception cref="ArgumentException">The link names a password, which is not kept: such a link is configured at the brokers.</exception>
    public async Task<ClusterLinkStatus> CreateLinkAsync(ClusterLinkConfig config, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(config);
        if (_links.ContainsKey(config.LinkId))
            throw new InvalidOperationException($"Link {config.LinkId} already exists");
        if (config.SaslPassword is not null || config.SslKeyPassword is not null)
            throw new ArgumentException("A link with a password is set up in the configuration of the brokers", nameof(config));

        await _store.WriteAsync(config.LinkId, new StoredClusterLink(config, Paused: false), ct).ConfigureAwait(false);
        await ReconcileAsync(ct).ConfigureAwait(false);
        if (_links.TryGetValue(config.LinkId, out var running))
            await running.FirstLook.WaitAsync(ct).ConfigureAwait(false);
        return GetLinkStatus(config.LinkId);
    }

    /// <summary>
    /// Removes a link. Its mirrors stay as they are, read-only; promote or fail over those that are to be written to
    /// before.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no such link, or the brokers' configuration has it.</exception>
    public async Task RemoveLinkAsync(string linkId, CancellationToken ct = default)
    {
        Known(linkId);
        if (IsConfigured(linkId))
            throw new InvalidOperationException($"Link {linkId} is set up in the configuration of the brokers, and is removed there");
        await _store.WriteAsync(linkId, null, ct).ConfigureAwait(false);
        await ReconcileAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Whether the link is one of the broker's configuration, rather than made at runtime.</summary>
    public bool IsConfigured(string linkId) => _configured.ContainsKey(linkId);

    /// <summary>Stops mirroring over a link, on every broker and over a restart, until <see cref="ResumeLinkAsync"/>.</summary>
    public Task PauseLinkAsync(string linkId, CancellationToken ct = default) => SetPausedAsync(linkId, true, ct);

    /// <summary>Goes on mirroring over a paused link, and waits for word of the remote cluster.</summary>
    public async Task ResumeLinkAsync(string linkId, CancellationToken ct = default)
    {
        await SetPausedAsync(linkId, false, ct).ConfigureAwait(false);
        await Known(linkId).Link.ConnectAsync(ct).ConfigureAwait(false);
    }

    private async Task SetPausedAsync(string linkId, bool paused, CancellationToken ct)
    {
        var running = Known(linkId);
        var link = IsConfigured(linkId)
            ? paused ? new StoredClusterLink(null, true) : null
            : new StoredClusterLink(running.Link.Config, paused);
        await _store.WriteAsync(linkId, link, ct).ConfigureAwait(false);
        await ReconcileAsync(ct).ConfigureAwait(false);
    }

    private RunningLink Known(string linkId)
        => _links.TryGetValue(linkId, out var running) ? running : throw new InvalidOperationException($"Link {linkId} not found");

    /// <summary>How a link is doing. The lag is that of the partitions this broker leads; see <see cref="GetMirrorsAsync"/>.</summary>
    public ClusterLinkStatus GetLinkStatus(string linkId) => GetLinkStatusOrNull(linkId) ?? throw new InvalidOperationException($"Link {linkId} not found");

    /// <summary>How a link is doing, <c>null</c> where there is no such link.</summary>
    public ClusterLinkStatus? GetLinkStatusOrNull(string linkId)
        => _links.TryGetValue(linkId, out var running)
            ? new ClusterLinkStatus
            {
                LinkId = linkId,
                State = running.Link.State,
                RemoteClusterId = running.Link.Config.RemoteClusterId ?? running.Link.Remote.Metadata?.ClusterId,
                MirroredTopicCount = MirrorTopicManager.GetMirrorTopicsForLink(linkId).Count,
                TotalLagMessages = running.Fetcher.GetTotalLag(),
                LastFetchTimestamp = running.Link.LastFetchTimestamp,
                ErrorMessage = running.Link.ErrorMessage,
            }
            : null;

    /// <summary>How every link is doing.</summary>
    public List<ClusterLinkStatus> GetAllLinks()
        => [.. _links.Keys.Order(StringComparer.Ordinal).Select(GetLinkStatusOrNull).OfType<ClusterLinkStatus>()];

    /// <summary>
    /// The mirrors of a link with how far each partition is, at its leader, and where the topic it mirrors ends now.
    /// The latter is unknown while the remote cluster does not answer.
    /// </summary>
    public async Task<IReadOnlyList<MirrorTopicProgress>> GetMirrorsAsync(string linkId, CancellationToken ct = default)
    {
        var running = Known(linkId);
        return await ProgressAsync(running, MirrorTopicManager.GetMirrorTopicsForLink(linkId), ct).ConfigureAwait(false);
    }

    private async Task<IReadOnlyList<MirrorTopicProgress>> ProgressAsync(
        RunningLink running, IReadOnlyList<MirrorTopicState> mirrors, CancellationToken ct)
    {
        IReadOnlyDictionary<(string Topic, int Partition), long> theirs = new Dictionary<(string, int), long>();
        try
        {
            theirs = await running.Link.Remote.OffsetsAsync(
                mirrors.SelectMany(m => Enumerable.Range(0, m.PartitionCount).Select(p => (m.SourceTopic, p))).Distinct(),
                RemoteApi.Latest, ct).ConfigureAwait(false);
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            // Unknown, which is what the answer says.
        }

        var ours = await _broker.EndsAsync(
            _logManager, [.. mirrors.Select(m => _logManager.KnownTopic(m.Topic)).OfType<TopicMetadata>()], ct).ConfigureAwait(false);
        return
        [
            .. mirrors.Select(m => new MirrorTopicProgress(m.Topic, m.SourceTopic,
            [
                .. Enumerable.Range(0, m.PartitionCount).Select(p =>
                {
                    var partition = new TopicPartition { Topic = m.Topic, Partition = p };
                    return new MirrorPartitionProgress(
                        p,
                        ours.TryGetValue(partition, out var end) ? end : null,
                        theirs.TryGetValue((m.SourceTopic, p), out var remoteEnd) ? remoteEnd : null,
                        running.Fetcher.ProblemOf(partition));
                }),
            ])),
        ];
    }

    /// <summary>
    /// Makes a mirror an ordinary topic once it has all the remote cluster has: a planned move, for which the producers
    /// there have stopped. The offsets of the consumer groups are taken over once more before.
    /// </summary>
    /// <returns>
    /// The lag that was left when the time was up: 0 where the topic was promoted, more where it is a mirror still,
    /// <c>null</c> where it is none.
    /// </returns>
    public async Task<long?> PromoteMirrorTopicAsync(string topic, TimeSpan timeout, CancellationToken ct = default)
    {
        if (MirrorTopicManager.GetMirrorTopicState(topic) is not { } mirror || !_links.TryGetValue(mirror.LinkId, out var running))
            return null;

        return await MirrorTopicManager.PromoteMirrorTopicAsync(topic, async token =>
        {
            var partitions = (await ProgressAsync(running, [mirror], token).ConfigureAwait(false))[0].Partitions;
            // A partition that cannot be compared is not known to be complete.
            if (partitions.Any(p => p.Lag is null))
                return long.MaxValue;
            var lag = partitions.Sum(p => p.Lag!.Value);
            if (lag == 0)
                await running.TakeOffsetsAsync(token).ConfigureAwait(false);
            return lag;
        }, timeout, cancellationToken: ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes a mirror an ordinary topic at once: the remote cluster is lost. What it was behind is missing.
    /// </summary>
    public Task<bool> FailoverMirrorTopicAsync(string topic, CancellationToken ct = default)
        => MirrorTopicManager.FailoverMirrorTopicAsync(topic, ct);

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        await _stop.CancelAsync().ConfigureAwait(false);
        if (_following is { } following)
            await following.ConfigureAwait(false);

        // Once a change that is under way is through.
        await _changing.WaitAsync().ConfigureAwait(false);
        await Task.WhenAll(_links.Values.Select(l => l.DisposeAsync().AsTask())).ConfigureAwait(false);
        _links.Clear();
        _changing.Dispose();
        _geoMetrics.Dispose();
        _stop.Dispose();
    }

    /// <summary>A link and all that runs for it on this broker.</summary>
    private sealed class RunningLink : IAsyncDisposable
    {
        // How soon a link that failed at something tries again, whatever its intervals are.
        private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(5);

        private readonly ClusterLinkManager _manager;
        private readonly ConfigSyncService _configs;
        private readonly ConsumerOffsetSyncService _offsets;
        private readonly SemaphoreSlim _takingOffsets = new(1, 1);
        private readonly AclSyncService? _acls;
        private readonly CancellationTokenSource _stop = new();
        private readonly TaskCompletionSource _firstLook = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly HashSet<string> _passedOver = new(StringComparer.Ordinal);
        private readonly List<Task> _loops = [];

        public RunningLink(ClusterLinkManager manager, ClusterLinkConfig config)
        {
            _manager = manager;
            Link = new ClusterLink(config, manager._peerTransport, manager._logger);
            Fetcher = new GeoReplicaFetcher(
                Link, manager._logManager, manager._metrics, manager._logger, manager._broker.IsLedHere, manager._geoMetrics);
            _configs = new ConfigSyncService(Link, manager._logManager, manager.MirrorTopicManager, manager._logger);
            _offsets = new ConsumerOffsetSyncService(Link, manager._logManager, manager.MirrorTopicManager, manager._broker, manager._logger);
            _acls = config.SyncAcls && manager._broker.Acls is { } acls ? new AclSyncService(Link, acls, manager._logger) : null;
        }

        public ClusterLink Link { get; }

        public GeoReplicaFetcher Fetcher { get; }

        /// <summary>Completes when the link has asked the remote cluster for the first time, whatever came of it.</summary>
        public Task FirstLook => _firstLook.Task;

        public void Start()
        {
            Fetcher.Start();
            _loops.Add(RepeatAsync("its topics", Link.Config.MetadataSyncIntervalMs, FindTopicsAsync));
            if (Link.Config.SyncConsumerOffsets)
                _loops.Add(RepeatAsync("consumer offsets", Link.Config.ConsumerOffsetSyncIntervalMs, TakeOffsetsAsync));
            if (_acls is not null)
                _loops.Add(RepeatAsync("ACLs", Link.Config.MetadataSyncIntervalMs, _acls.SyncAsync));
        }

        private Task RepeatAsync(string what, int intervalMs, Func<CancellationToken, Task> work) => Task.Run(async () =>
        {
            var ct = _stop.Token;
            var interval = TimeSpan.FromMilliseconds(intervalMs);
            while (!ct.IsCancellationRequested)
            {
                var stateChanged = Link.StateChanged;
                var wait = interval;
                try
                {
                    if (Link.State != ClusterLinkState.Paused)
                        await work(ct).ConfigureAwait(false);
                }
                catch (Exception) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    wait = interval < RetryInterval ? interval : RetryInterval;
                    // A remote cluster that does not answer is the link's state, and was told once.
                    if (Link.State != ClusterLinkState.Error)
                        _manager.LogSyncFailed(LogSanitizer.Sanitize(Link.LinkId), what, ex);
                }
                finally
                {
                    _firstLook.TrySetResult();
                }

                // A link that is resumed does not wait for its turn.
                var paused = Link.State == ClusterLinkState.Paused;
                await (paused ? stateChanged.WaitAsync(ct) : Task.Delay(wait, ct)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            _firstLook.TrySetResult();
        }, CancellationToken.None);

        public async Task<int> TakeOffsetsAsync(CancellationToken ct)
        {
            if (!Link.Config.SyncConsumerOffsets)
                return 0;
            await _takingOffsets.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                // The first round may come before the first word of the remote cluster.
                if (Link.Remote.Metadata is null)
                    await Link.ConnectAsync(ct).ConfigureAwait(false);
                return await _offsets.SyncAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                _takingOffsets.Release();
            }
        }

        // Every broker needs to know who leads what over there; one of them makes the mirrors.
        private async Task FindTopicsAsync(CancellationToken ct)
        {
            await Link.ConnectAsync(ct).ConfigureAwait(false);
            _firstLook.TrySetResult();
            if (!_manager._broker.IsController())
                return;

            var filter = TopicFilterPattern.Compile(Link.Config.TopicFilter);
            var excluded = Link.Config.TopicExcludes.ToHashSet(StringComparer.Ordinal);
            // What a broker keeps for itself is not the remote's data: it has its own.
            var matching = Link.Remote.Metadata!.Topics.Values
                .Where(t => !t.IsInternal && !t.Name.StartsWith("__", StringComparison.Ordinal)
                    && !t.Name.StartsWith("_surgewave", StringComparison.Ordinal)
                    && !excluded.Contains(t.Name) && TopicFilterPattern.Matches(filter, t.Name))
                .ToList();

            var logs = _manager._logManager;
            var fresh = new List<RemoteTopic>();
            foreach (var source in matching)
            {
                var name = Link.Config.TopicPrefix + source.Name;
                if (logs.KnownTopic(name) is not { } known)
                    fresh.Add(source);
                else if (known.SourceLinkId == Link.LinkId)
                {
                    if (source.Leaders.Length > known.PartitionCount)
                        await logs.AddMirrorPartitionsAsync(name, source.Leaders.Length, ct).ConfigureAwait(false);
                }
                else if (_passedOver.Add(name))
                    _manager.LogTopicPassedOver(LogSanitizer.Sanitize(name), LogSanitizer.Sanitize(Link.LinkId));
            }

            if (fresh.Count > 0)
                await MakeMirrorsAsync(fresh, ct).ConfigureAwait(false);
            if (Link.Config.SyncTopicConfigs)
                await _configs.SyncAsync(ct).ConfigureAwait(false);
        }

        private async Task MakeMirrorsAsync(List<RemoteTopic> topics, CancellationToken ct)
        {
            var configs = await Link.Remote.TopicConfigsAsync([.. topics.Select(t => t.Name)], ct).ConfigureAwait(false);
            List<Exception>? failed = null;
            foreach (var source in topics)
            {
                var config = configs.GetValueOrDefault(source.Name) ?? new Dictionary<string, string>();
                // Two clusters that mirror each other's topics under a prefix would mirror the mirrors without end.
                if (Link.Config.TopicPrefix.Length > 0 && config.ContainsKey(MirrorTopicConfig.Link))
                    continue;
                try
                {
                    await _manager.MirrorTopicManager.CreateMirrorTopicAsync(
                        Link.LinkId, source.Name, source.Leaders.Length, Link.Config.TopicPrefix + source.Name,
                        _manager._broker.ReplicationFactor(), Link.Config.SyncTopicConfigs ? ConfigSyncService.Mirrored(config) : null,
                        ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    // One topic that cannot be made, for its name say, is not to keep the others from it.
                    (failed ??= []).Add(ex);
                }
            }
            if (failed is not null)
                throw new AggregateException(failed);
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync().ConfigureAwait(false);
            await Fetcher.DisposeAsync().ConfigureAwait(false);
            await Task.WhenAll(_loops).ConfigureAwait(false);
            await Link.DisposeAsync().ConfigureAwait(false);
            _takingOffsets.Dispose();
            _stop.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Cluster link manager started with {LinkCount} links")]
    private partial void LogManagerStarted(int linkCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "Cluster link {LinkId} to {Remote} started")]
    private partial void LogLinkStarted(string linkId, string remote);

    [LoggerMessage(Level = LogLevel.Information, Message = "Cluster link {LinkId} removed")]
    private partial void LogLinkRemoved(string linkId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cluster link {LinkId} could not bring {What} up to date; it tries again")]
    private partial void LogSyncFailed(string linkId, string what, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Topic {Topic} exists and is no mirror of link {LinkId}, which leaves it alone")]
    private partial void LogTopicPassedOver(string topic, string linkId);

    [LoggerMessage(Level = LogLevel.Error, Message = "The cluster links could not be compared with those that are kept")]
    private partial void LogStoreNotFollowed(Exception ex);
}

/// <summary>A mirror topic and how far each of its partitions is.</summary>
public sealed record MirrorTopicProgress(string Topic, string SourceTopic, IReadOnlyList<MirrorPartitionProgress> Partitions)
{
    /// <summary>How many records the mirror is behind, <c>null</c> where that is not known of a partition.</summary>
    public long? Lag => Partitions.All(p => p.Lag is not null) ? Partitions.Sum(p => p.Lag!.Value) : null;
}

/// <summary>
/// A partition of a mirror: where it ends here and in the remote cluster, <c>null</c> where that did not answer, and
/// what keeps it from going on.
/// </summary>
public sealed record MirrorPartitionProgress(int Partition, long? EndOffset, long? SourceEndOffset, string? Problem)
{
    /// <summary>How many records the partition is behind.</summary>
    public long? Lag => EndOffset is { } here && SourceEndOffset is { } there ? Math.Max(0, there - here) : null;
}
