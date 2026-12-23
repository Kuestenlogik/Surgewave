using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// #60 Inc5 — the transport gate for the controller→replica control plane. Every call re-reads
/// <see cref="ClusterState.FinalizedInterBrokerProtocol"/> (the MIN over all registered brokers, Inc3)
/// and routes to the <see cref="NativeControllerClient"/> when the whole cluster speaks
/// <see cref="InterBrokerProtocolFeature.Native"/>, else to the legacy Kafka-wire client. Because the
/// finalized level is the cluster minimum, selecting native here guarantees EVERY peer can receive
/// native frames; and because the level is re-read per send, an old broker joining mid-flight
/// immediately drops the cluster back to the Kafka wire (rolling-upgrade safe, both directions).
/// <para>
/// A broker without the Kafka plugin passes <c>null</c> as the fallback: while the cluster is pinned
/// to <see cref="InterBrokerProtocolFeature.KafkaWire"/> its pushes are dropped (logged) — the same
/// single-broker behavior such a deployment has today — and flow natively once the cluster finalizes
/// to native (plugin-free clustering completes with native registration, Inc6).
/// </para>
/// </summary>
public sealed partial class GatedControllerReplicaRpc : IIsrChangeNotifier
{
    /// <summary>
    /// DI service key under which the Kafka plugin registers its wire client
    /// (keyed <see cref="IIsrChangeNotifier"/>), so the broker host can compose it as this gate's
    /// fallback without an unkeyed registration clash.
    /// </summary>
    public const string WireFallbackServiceKey = "controller-replica-rpc:kafka-wire";

    private readonly ClusterState _clusterState;
    private readonly IIsrChangeNotifier _nativeClient;
    private readonly IIsrChangeNotifier? _kafkaWireFallback;
    private readonly ILogger<GatedControllerReplicaRpc> _logger;

    /// <summary>
    /// Creates the client that uses the native protocol with brokers that speak it, and the Kafka protocol with
    /// others.
    /// </summary>
    public GatedControllerReplicaRpc(
        ClusterState clusterState,
        IIsrChangeNotifier nativeClient,
        IIsrChangeNotifier? kafkaWireFallback,
        ILogger<GatedControllerReplicaRpc> logger)
    {
        _clusterState = clusterState;
        _nativeClient = nativeClient;
        _kafkaWireFallback = kafkaWireFallback;
        _logger = logger;
    }

    /// <inheritdoc/>
    public Task<bool> NotifyIsrChangedAsync(
        TopicPartition tp,
        int leaderId,
        int leaderEpoch,
        IReadOnlyList<int> isr,
        CancellationToken ct = default)
    {
        // The controller's own report goes on no wire, so the wire level does not choose its way: the native client
        // hands it to the metadata log (#176), and the Kafka-wire client has nothing to hand it to and answers "not
        // taken". Routed by the level, the report was dropped for as long as the cluster was finalized to the Kafka
        // wire — as it is until every broker named in the cluster nodes has registered — and on every other broker
        // the ISR of a partition the controller leads stayed the controller alone.
        if (_clusterState.ControllerId == _clusterState.LocalBrokerId)
            return _nativeClient.NotifyIsrChangedAsync(tp, leaderId, leaderEpoch, isr, ct);

        return Select()?.NotifyIsrChangedAsync(tp, leaderId, leaderEpoch, isr, ct) ?? Task.FromResult(false);
    }

    private IIsrChangeNotifier? Select()
    {
        if (_clusterState.FinalizedInterBrokerProtocol >= InterBrokerProtocolFeature.Native)
            return _nativeClient;

        if (_kafkaWireFallback is null)
        {
            // Cluster is pinned to the Kafka wire but this broker cannot speak it (no Kafka plugin).
            // Best-effort control plane: drop, exactly like the pre-Inc5 native-only broker did.
            LogNoTransport();
            return null;
        }

        return _kafkaWireFallback;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Dropping ISR report: cluster is finalized to the Kafka wire but no Kafka-wire client is available (native-only broker)")]
    private partial void LogNoTransport();
}
