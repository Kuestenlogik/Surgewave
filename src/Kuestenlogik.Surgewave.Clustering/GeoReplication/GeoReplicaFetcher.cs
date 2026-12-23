using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Core.Exceptions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// Copies the records of a link's mirror topics from the remote cluster into the partitions this broker leads, each
/// batch at the offset it has there. The other replicas follow this broker as they do for any topic.
/// </summary>
/// <remarks>
/// What it fetches follows from the topics the broker knows, asked for anew at every round (#7): a partition this
/// broker comes to lead is fetched from here on, and one of a promoted topic no more, whichever broker was asked for it.
/// </remarks>
public sealed partial class GeoReplicaFetcher : IAsyncDisposable
{
    // How long a remote broker that failed, and a partition that cannot go on, are left alone.
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan StuckPause = TimeSpan.FromSeconds(30);

    private const short OffsetOutOfRange = 1;

    private readonly ClusterLink _link;
    private readonly LogManager _logManager;
    private readonly Func<TopicPartition, bool> _isLedHere;
    private readonly GeoReplicationMetrics? _geoMetrics;
    private readonly IClusteringMetrics? _metrics;
    private readonly ILogger _logger;

    private readonly ConcurrentDictionary<TopicPartition, long> _lag = new();
    private readonly ConcurrentDictionary<TopicPartition, Stuck> _stuck = new();
    // Where the remote cluster's log begins, for a partition whose copy here ends before it.
    private readonly ConcurrentDictionary<TopicPartition, long> _beginsAt = new();
    private readonly ChangeSignal _lagChanged = new();
    private readonly CancellationTokenSource _stop = new();
    private Task? _loop;
    private int _disposed;

    /// <param name="link">The link whose mirrors are fetched.</param>
    /// <param name="logManager">Where they are kept.</param>
    /// <param name="metrics">The broker's replication metrics.</param>
    /// <param name="logger">The log.</param>
    /// <param name="isLedHere">Whether this broker leads a partition; it does where there is no cluster.</param>
    /// <param name="geoMetrics">The metrics of the links.</param>
    public GeoReplicaFetcher(
        ClusterLink link, LogManager logManager, IClusteringMetrics? metrics, ILogger logger,
        Func<TopicPartition, bool>? isLedHere = null, GeoReplicationMetrics? geoMetrics = null)
    {
        _link = link;
        _logManager = logManager;
        _metrics = metrics;
        _logger = logger;
        _isLedHere = isLedHere ?? (static _ => true);
        _geoMetrics = geoMetrics;
    }

    /// <summary>
    /// Completes at the next fetch that says how far behind a partition is. Take it before looking at the lag, then
    /// await it.
    /// </summary>
    public Task LagChanged => _lagChanged.Next;

    /// <summary>Starts fetching.</summary>
    public void Start() => _loop ??= Task.Run(() => RunAsync(_stop.Token), CancellationToken.None);

    /// <summary>How many records a partition that this broker fetches is behind the remote cluster.</summary>
    public long GetLag(TopicPartition partition) => _lag.GetValueOrDefault(partition);

    /// <summary>How many records the partitions that this broker fetches are behind the remote cluster.</summary>
    public long GetTotalLag() => _lag.Values.Sum();

    /// <summary>Why the partition is not mirrored any further, <c>null</c> where it is.</summary>
    public string? ProblemOf(TopicPartition partition) => _stuck.TryGetValue(partition, out var stuck) ? stuck.Reason : null;

    private async Task RunAsync(CancellationToken ct)
    {
        // One fetch at a time to a broker over a connection; the partitions of one in flight are in no other, also
        // where their leader has changed meanwhile.
        var inFlight = new Dictionary<(RemoteEndpoint Leader, int Lane), (Task Fetch, HashSet<TopicPartition> Partitions)>();
        var pauses = new ConcurrentDictionary<RemoteEndpoint, Pause>();
        var round = 0;
        while (!ct.IsCancellationRequested)
        {
            var stateChanged = _link.StateChanged;
            var topicsChanged = _logManager.TopicsChanged;
            try
            {
                foreach (var done in inFlight.Where(f => f.Value.Fetch.IsCompleted).Select(f => f.Key).ToList())
                    inFlight.Remove(done);

                if (_link.State != ClusterLinkState.Paused)
                    Dispatch(inFlight, pauses, round++, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                LogRoundFailed(_link.LinkId, ex);
            }

            var wait = Task.Delay(TimeSpan.FromMilliseconds(Math.Clamp(_link.Config.FetchIntervalMs, 10, 500)), ct);
            await Task.WhenAny([wait, stateChanged, topicsChanged, .. inFlight.Values.Select(f => f.Fetch)]).ConfigureAwait(false);
        }

        await Task.WhenAll(inFlight.Values.Select(f => f.Fetch)).ConfigureAwait(false);
    }

    private void Dispatch(
        Dictionary<(RemoteEndpoint Leader, int Lane), (Task Fetch, HashSet<TopicPartition> Partitions)> inFlight,
        ConcurrentDictionary<RemoteEndpoint, Pause> pauses, int round, CancellationToken ct)
    {
        var busy = inFlight.Values.SelectMany(f => f.Partitions).ToHashSet();
        var mirrored = Mirrored();
        foreach (var gone in _lag.Keys.Where(p => !mirrored.ContainsKey(p)).ToList())
        {
            _lag.TryRemove(gone, out _);
            _stuck.TryRemove(gone, out _);
            _beginsAt.TryRemove(gone, out _);
            _lagChanged.Notify();
        }

        var now = DateTimeOffset.UtcNow;
        var due = mirrored
            .Where(p => !busy.Contains(p.Key) && !(_stuck.TryGetValue(p.Key, out var stuck) && stuck.Until > now))
            .Select(p => (Partition: p.Key, Source: p.Value, Leader: _link.Remote.LeaderOf(p.Value, p.Key.Partition)))
            .Where(p => p.Leader is not null)
            .GroupBy(p => (Leader: p.Leader!.Value, Lane: Lane(p.Partition)));
        foreach (var share in due)
        {
            if (inFlight.ContainsKey(share.Key) || pauses.TryGetValue(share.Key.Leader, out var pause) && pause.Until > now)
                continue;

            // Another partition first at every round: an answer that is full has nothing of the last ones.
            var partitions = share.Select(p => (p.Partition, p.Source)).ToList();
            var first = round % partitions.Count;
            partitions = [.. partitions[first..], .. partitions[..first]];
            inFlight[share.Key] = (
                Task.Run(() => FetchAsync(share.Key.Leader, share.Key.Lane, partitions, pauses, ct), CancellationToken.None),
                [.. partitions.Select(p => p.Partition)]);
        }
    }

    // The partitions this broker fills, with the name of the topic each has in the remote cluster.
    private Dictionary<TopicPartition, string> Mirrored()
    {
        var mirrored = new Dictionary<TopicPartition, string>();
        foreach (var topic in _logManager.KnownTopics())
        {
            if (topic.SourceLinkId != _link.LinkId)
                continue;
            for (var i = 0; i < topic.PartitionCount; i++)
            {
                var partition = new TopicPartition { Topic = topic.Name, Partition = i };
                if (_isLedHere(partition) && !_logManager.IsLogDirOffline(partition))
                    mirrored[partition] = topic.SourceTopic!;
            }
        }
        return mirrored;
    }

    private int Lane(TopicPartition partition)
        => (int)((uint)HashCode.Combine(partition.Topic, partition.Partition) % (uint)Math.Max(1, _link.Config.FetcherThreads));

    private async Task FetchAsync(
        RemoteEndpoint leader, int lane, List<(TopicPartition Partition, string Source)> partitions,
        ConcurrentDictionary<RemoteEndpoint, Pause> pauses, CancellationToken ct)
    {
        try
        {
            var asked = partitions.ToDictionary(p => (p.Source, p.Partition.Partition), p => p.Partition);
            var fetched = await _link.Remote.FetchAsync(
                leader, $"fetch-{lane}",
                [.. partitions.Select(p => (p.Source, p.Partition.Partition, NextOffset(p.Partition)))],
                _link.Config.FetchMaxBytes, TimeSpan.FromMilliseconds(_link.Config.FetchIntervalMs), ct).ConfigureAwait(false);
            pauses.TryRemove(leader, out _);
            _geoMetrics?.RecordFetch(_link.LinkId);

            // Paused while the fetch stood at the remote cluster: what it brings may have been written after that. It is
            // fetched again when the link goes on.
            if (_link.State == ClusterLinkState.Paused)
                return;

            var elsewhere = false;
            foreach (var (source, records) in fetched)
            {
                if (!asked.TryGetValue(source, out var partition))
                    continue;
                if (records.Error == 0)
                    await AppendAsync(partition, records, ct).ConfigureAwait(false);
                else if (records.Error == OffsetOutOfRange)
                    await FindBeginningAsync(partition, source, ct).ConfigureAwait(false);
                else if (IsAnsweredElsewhere(records.Error))
                    elsewhere = true;
                else
                    SetStuck(partition, $"The remote cluster refuses the fetch: error {records.Error}", LongestPause);
            }

            // The partitions have another leader, or the topic has gone: the metadata says which.
            if (elsewhere)
            {
                await _link.ConnectAsync(ct).ConfigureAwait(false);
                await Task.Delay(100, ct).ConfigureAwait(false);
            }
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            // The link is taken down.
        }
        catch (Exception ex)
        {
            _geoMetrics?.RecordError(_link.LinkId);
            var pause = pauses.AddOrUpdate(leader, static _ => Pause.First, static (_, p) => p.Next(LongestPause));
            LogFetchFailed(_link.LinkId, leader.ToString(), pause.Length.TotalMilliseconds, ex);
            try { await _link.ConnectAsync(ct).ConfigureAwait(false); }
            catch (Exception) { /* The link's state says so. */ }
        }
    }

    // Unknown topic or partition, no leader, not the leader, no replica, and an epoch or a topic id of before.
    private static bool IsAnsweredElsewhere(short error) => error is 3 or 5 or 6 or 9 or 74 or 75 or 76 or 100 or 103;

    private long NextOffset(TopicPartition partition)
        => Math.Max(_logManager.GetLog(partition)?.NextOffset ?? 0, _beginsAt.GetValueOrDefault(partition));

    private async Task AppendAsync(TopicPartition partition, RemoteRecords fetched, CancellationToken ct)
    {
        // Promoted, or led by another broker, since the fetch went out.
        if (_logManager.KnownTopic(partition.Topic)?.SourceLinkId != _link.LinkId || !_isLedHere(partition))
            return;

        // The section holds complete batches, and maybe the beginning of one more at its end. Each is appended at the
        // offset it has in the remote cluster, its checksum compared (#92, #93).
        var log = _logManager.GetOrCreateLog(partition);
        var section = fetched.Records;
        var before = log.NextOffset;
        if (!section.IsEmpty)
        {
            var bytes = System.Runtime.InteropServices.MemoryMarshal.TryGetArray(section, out var array)
                ? array
                : new ArraySegment<byte>(section.ToArray());
            var cursor = 0;
            var batches = 0;
            try
            {
                while (RecordBatchValidator.TryReadBatchBoundary(bytes, cursor, out var length, out var offset, out _))
                {
                    batches++;
                    // A gap is one of the remote's own: compacted away there, or past its retention.
                    if (offset >= log.NextOffset)
                    {
                        await log.AppendBatchAtOffsetAsync(
                            bytes.Array!, bytes.Offset + cursor, length, offset, BatchCrcMode.Validate, ct).ConfigureAwait(false);
                    }
                    cursor += length;
                }
            }
            catch (DataCorruptionException ex)
            {
                // What stands before the corrupt batch is good; the next fetch asks from there.
                LogCorruptBatch(partition.Topic, partition.Partition, ex);
                SetStuck(partition, "The remote cluster sent a corrupt batch", TimeSpan.FromSeconds(1));
            }

            if (batches > 0 && log.NextOffset > before)
            {
                _stuck.TryRemove(partition, out _);
                _beginsAt.TryRemove(partition, out _);
                _link.LastFetchTimestamp = DateTimeOffset.UtcNow;
                _metrics?.RecordReplicationBytes(partition.Topic, partition.Partition, cursor);
                _geoMetrics?.RecordBytesReplicated(_link.LinkId, partition.Topic, cursor);
            }
            else if (batches > 0)
            {
                SetStuck(partition, $"The batches of the remote cluster do not go on from offset {before}, where the mirror ends", StuckPause);
            }
        }

        var lag = Math.Max(0, fetched.HighWatermark - NextOffset(partition));
        _lag[partition] = lag;
        _metrics?.RecordReplicationLag(partition.Topic, partition.Partition, lag);
        _geoMetrics?.RecordLagMessages(_link.LinkId, partition.Topic, partition.Partition, lag);
        _lagChanged.Notify();
    }

    // The remote cluster has no such offset: its retention has overtaken the mirror, which goes on where the remote's
    // log begins now, or its log ends before the mirror does.
    private async Task FindBeginningAsync(TopicPartition partition, (string Topic, int Partition) source, CancellationToken ct)
    {
        var next = NextOffset(partition);
        var beginning = (await _link.Remote.OffsetsAsync([source], RemoteApi.Earliest, ct).ConfigureAwait(false)).GetValueOrDefault(source, -1);
        if (beginning > next)
        {
            LogRecordsMissed(partition.Topic, partition.Partition, next, beginning);
            _beginsAt[partition] = beginning;
        }
        else if (beginning >= 0)
        {
            SetStuck(partition, $"The mirror ends at offset {next}, which the remote cluster does not have: its log was cut or the topic made anew", StuckPause);
        }
    }

    private void SetStuck(TopicPartition partition, string reason, TimeSpan pause)
    {
        if (ProblemOf(partition) != reason)
            LogStuck(partition.Topic, partition.Partition, reason);
        _stuck[partition] = new Stuck(reason, DateTimeOffset.UtcNow + pause);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        await _stop.CancelAsync().ConfigureAwait(false);
        if (_loop is { } loop)
            await loop.ConfigureAwait(false);
        _stop.Dispose();
    }

    private readonly record struct Stuck(string Reason, DateTimeOffset Until);

    private readonly record struct Pause(TimeSpan Length, DateTimeOffset Until)
    {
        public static Pause First => For(TimeSpan.FromMilliseconds(250));

        public Pause Next(TimeSpan longest) => For(TimeSpan.FromTicks(Math.Min(Length.Ticks * 2, longest.Ticks)));

        private static Pause For(TimeSpan length) => new(length, DateTimeOffset.UtcNow + length);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Refused a corrupt batch of the remote cluster for {Topic}-{Partition}; what came before it is kept")]
    private partial void LogCorruptBatch(string topic, int partition, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Mirror {Topic}-{Partition} goes on at offset {Beginning}: the remote cluster no longer has the records from {Next}")]
    private partial void LogRecordsMissed(string topic, int partition, long next, long beginning);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Mirror {Topic}-{Partition} does not go on: {Reason}")]
    private partial void LogStuck(string topic, int partition, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cluster link {LinkId} could not fetch from {Leader}; again in {PauseMs} ms")]
    private partial void LogFetchFailed(string linkId, string leader, double pauseMs, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Cluster link {LinkId} could not plan its fetches")]
    private partial void LogRoundFailed(string linkId, Exception ex);
}
