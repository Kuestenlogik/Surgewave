using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// A link to a remote cluster, Kafka or Surgewave, whose topics are mirrored here. It speaks Kafka's protocol to the
/// remote cluster as a client does, over <see cref="IPeerTransport"/>.
/// </summary>
/// <remarks>
/// A link does not end with a connection (#7): it says that it is in error while the remote cluster does not answer,
/// goes on asking, and is active again once it does.
/// </remarks>
public sealed partial class ClusterLink : IAsyncDisposable
{
    private readonly ILogger _logger;
    private readonly ChangeSignal _stateChanged = new();
    private volatile bool _paused;
    private volatile bool _answered;
    private volatile string? _error;
    private long _lastFetch;

    /// <summary>Creates the link; it connects as it is used.</summary>
    public ClusterLink(ClusterLinkConfig config, IPeerTransport peerTransport, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(config);
        Config = config;
        _logger = logger;
        Remote = new RemoteCluster(config, peerTransport);
    }

    /// <summary>The id of the link.</summary>
    public string LinkId => Config.LinkId;

    /// <summary>What the link was set up with.</summary>
    public ClusterLinkConfig Config { get; }

    /// <summary>The cluster the link leads to.</summary>
    internal RemoteCluster Remote { get; }

    /// <summary>How the link is doing.</summary>
    public ClusterLinkState State =>
        _paused ? ClusterLinkState.Paused
        : _error is not null ? ClusterLinkState.Error
        : _answered ? ClusterLinkState.Active
        : ClusterLinkState.Initializing;

    /// <summary>Why the link is in error.</summary>
    public string? ErrorMessage => _error;

    /// <summary>Completes at the next change of <see cref="State"/>. Take it before looking, then await it.</summary>
    public Task StateChanged => _stateChanged.Next;

    /// <summary>When the link last fetched records.</summary>
    public DateTimeOffset? LastFetchTimestamp
    {
        get => Interlocked.Read(ref _lastFetch) is > 0 and var ticks ? new DateTimeOffset(ticks, TimeSpan.Zero) : null;
        internal set => Interlocked.Exchange(ref _lastFetch, value?.UtcTicks ?? 0);
    }

    /// <summary>Whether the link has a connection to a broker of the remote cluster.</summary>
    public bool IsConnected => Remote.IsConnected;

    /// <summary>Asks the remote cluster for its brokers and topics. The outcome is the link's state.</summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        try
        {
            var remote = await Remote.RefreshAsync(ct).ConfigureAwait(false);
            if (!_answered || _error is not null)
                LogConnected(LogSanitizer.Sanitize(LinkId), LogSanitizer.Sanitize(remote.ClusterId ?? "without an id"), remote.Brokers.Count);
            _answered = true;
            _error = null;
            _stateChanged.Notify();
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            // Told once, not at every attempt.
            if (_error is null)
                LogNotConnected(LogSanitizer.Sanitize(LinkId), LogSanitizer.Sanitize(Config.RemoteBootstrapServers), ex);
            _error = ex.Message;
            _stateChanged.Notify();
            throw;
        }
    }

    /// <summary>Stops mirroring until <see cref="Resume"/>; the mirrors stay read-only.</summary>
    public void Pause()
    {
        _paused = true;
        _stateChanged.Notify();
    }

    /// <summary>Goes on from where the mirrors end.</summary>
    public void Resume()
    {
        _paused = false;
        _stateChanged.Notify();
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => Remote.DisposeAsync();

    [LoggerMessage(Level = LogLevel.Information, Message = "Cluster link {LinkId} reached cluster {ClusterId} with {Brokers} brokers")]
    private partial void LogConnected(string linkId, string clusterId, int brokers);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cluster link {LinkId} does not reach {Remote}; it goes on trying")]
    private partial void LogNotConnected(string linkId, string remote, Exception ex);
}
