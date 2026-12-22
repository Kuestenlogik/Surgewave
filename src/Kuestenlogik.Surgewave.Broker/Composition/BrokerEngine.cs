using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.ConsumerGroupV2;
using Kuestenlogik.Surgewave.Broker.Lifecycle;
using Kuestenlogik.Surgewave.Broker.KeyValue;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Composition;

/// <summary>
/// The broker a host runs: its listener, its cluster where it is in one, and the order in which its parts are started
/// and stopped. Resolved from the services <see cref="SurgewaveBrokerServices.AddSurgewaveBroker"/> registered.
/// </summary>
/// <remarks>
/// A host calls <see cref="PrepareAsync"/>, has the listener bound with <see cref="SurgewaveBroker.StartAsync(Task, CancellationToken)"/>,
/// calls <see cref="StartAsync"/> and lets clients in once <see cref="ReadyForClientsAsync"/> completes. At the end it
/// calls <see cref="StopAsync"/> and disposes its services, which find everything stopped.
/// </remarks>
public sealed class BrokerEngine
{
    private readonly ILogger _logger;
    private readonly AuditLogger _audit;
    private readonly KvBucketManager _keyValueBuckets;
    private readonly GroupCoordinatorSweepService _groupSweep;
    private readonly OffsetStore _offsets;
    private readonly TransactionStateLog _transactionState;
    private readonly ShareStateStore _shareState;
    private readonly IReadOnlyList<IAsyncDisposable?> _overTheLogs;
    private readonly IReadOnlyList<IDisposable?> _logs;

    /// <summary>Resolves the broker's parts; starts nothing.</summary>
    public BrokerEngine(IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(services);

        _logger = services.GetRequiredService<ILogger<BrokerEngine>>();
        // First: a configured cluster id that is not the persisted one stops the start before anything is made for it.
        _ = services.GetRequiredService<Clustering.Cluster.ClusterIdManager>();
        LogManager = services.GetRequiredService<LogManager>();
        Cluster = services.GetService<BrokerCluster>();
        Listener = services.GetRequiredService<SurgewaveBroker>();
        _audit = services.GetRequiredService<AuditLogger>();
        _keyValueBuckets = services.GetRequiredService<KvBucketManager>();
        _offsets = services.GetRequiredService<OffsetStore>();
        _transactionState = services.GetRequiredService<TransactionStateLog>();
        _shareState = services.GetRequiredService<ShareStateStore>();

        var consumerGroups = services.GetRequiredService<ConsumerGroupV2Coordinator>();
        _groupSweep = services.GetRequiredService<GroupCoordinatorSweepService>();

        if (Cluster is not null)
        {
            // The native answers that describe the cluster describe it, not this broker alone (#272).
            Listener.SetClusterView(Cluster.View);
            // The rack-aware assignor asks where the partitions' replicas are (#132).
            consumerGroups.SetClusterView(Cluster.View);
            // An election asked for over the native protocol is held by the controller (#297).
            Listener.SetLeaderElector(Cluster.Controller);
        }

        _overTheLogs = [services.GetRequiredService<TransactionCoordinator>(), services.GetRequiredService<QueueViewManager>(), _audit];
        _logs =
        [
            services.GetService<DeduplicationManager>(),
            services.GetService<DelayIndex>(),
            services.GetService<TtlIndex>(),
            services.GetService<DlqManager>(),
            services.GetRequiredService<QuotaManager>(),
            services.GetRequiredService<BandwidthQuotaManager>(),
            _keyValueBuckets,
            services.GetRequiredService<BrokerMetrics>(),
            _offsets,
            LogManager,
        ];
    }

    /// <summary>The broker's client listener and what answers on it.</summary>
    public SurgewaveBroker Listener { get; }

    /// <summary>The broker's cluster; null where it is on its own.</summary>
    public BrokerCluster? Cluster { get; }

    /// <summary>The logs of the partitions.</summary>
    public LogManager LogManager { get; }

    /// <summary>What has to be there before the first client or peer: the audit log, the key-value buckets.</summary>
    public async Task PrepareAsync(CancellationToken cancellationToken)
    {
        await _audit.InitializeAsync(cancellationToken).ConfigureAwait(false);
        await _keyValueBuckets.RestoreFromTopicsAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Starts what the broker does beside answering its clients: its part in the cluster, or, on its own, the
    /// coordinators over their own logs.
    /// </summary>
    /// <param name="stopping">Cancelled once the broker has handed over its partitions, not when it begins to: see <see cref="BrokerCluster.StartAsync"/>.</param>
    public async Task StartAsync(CancellationToken stopping)
    {
        if (Cluster is not null)
        {
            await Cluster.StartAsync(stopping).ConfigureAwait(false);
        }
        else
        {
            await _offsets.StartLocalAsync(stopping).ConfigureAwait(false);
            await _transactionState.StartLocalAsync(stopping).ConfigureAwait(false);
            await _shareState.StartLocalAsync(stopping).ConfigureAwait(false);
        }

        // Members that died are removed though none of their group sends a heartbeat any more.
        await _groupSweep.StartAsync(stopping).ConfigureAwait(false);
    }

    /// <summary>
    /// The startup handshake (#250, #318): completes when the broker can answer its clients. In a cluster that is once
    /// it has caught up with the metadata log, which takes a majority of its voters; on its own, at once.
    /// </summary>
    public Task ReadyForClientsAsync(CancellationToken cancellationToken)
        => Cluster?.Controller.WaitForMetadataCaughtUpAsync(cancellationToken) ?? Task.CompletedTask;

    /// <summary>
    /// Stops the broker, each part after those that use it. A part that fails to stop is logged and keeps none of the
    /// others from stopping.
    /// </summary>
    /// <param name="overTheLogs">What a host put on top of the partitions' logs: stopped before they are.</param>
    /// <returns>True when every part stopped without a failure.</returns>
    public Task<bool> StopAsync(params IReadOnlyList<IAsyncDisposable?> overTheLogs)
    {
        var parts = new HostCleanup(_logger).Then(Cluster).Then(_groupSweep).Then(Listener);
        Add(Cluster?.AfterTheListener);
        Add(_overTheLogs);
        Add(overTheLogs);
        foreach (var part in _logs)
            parts.ThenDispose(part);
        return parts.RunAsync();

        void Add(IReadOnlyList<IAsyncDisposable?>? more)
        {
            foreach (var part in more ?? [])
                parts.Then(part);
        }
    }
}
