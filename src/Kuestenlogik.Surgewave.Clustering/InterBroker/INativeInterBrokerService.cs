using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;

namespace Kuestenlogik.Surgewave.Clustering.InterBroker;

/// <summary>
/// #60 Inc4/Inc5 — neutral server-side surface for native inter-broker control-plane RPCs. The native
/// receive server (<see cref="NativeInterBrokerServer"/>) decodes a frame and routes it here; the
/// concrete implementation applies the effect to local broker/cluster state. Kept protocol-neutral
/// (no Kafka DTOs) so it lives in <c>Clustering</c> and never pulls a Protocol.Kafka dependency.
/// <para>
/// Only the ops implemented so far appear here; later increments (native registration/heartbeat,
/// native txn markers) extend this surface as they wire their receive paths.
/// </para>
/// </summary>
public interface INativeInterBrokerService
{

    /// <summary>
    /// Apply a leader's reverse ISR report (#69) via the controller-side ISR applier. Returns
    /// <see cref="ClusterRpcStatus.NotController"/> when this broker is not the controller.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyIsrChangeAsync(AlterPartitionPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Register a broker with the cluster-membership authority (#60 Inc6b) — the native counterpart of
    /// the Kafka-wire BrokerRegistration. Returns <see cref="ClusterRpcStatus.NotController"/> when this
    /// broker is not the controller, so the caller retries against the real controller.
    /// </summary>
    ValueTask<BrokerRegistrationOutcome> RegisterBrokerAsync(BrokerRegistrationInput input, CancellationToken ct = default);

    /// <summary>
    /// Process a broker heartbeat (#60 Inc6b). Returns <see cref="ClusterRpcStatus.NotController"/> when
    /// this broker is not the controller.
    /// </summary>
    ValueTask<BrokerHeartbeatOutcome> HeartbeatAsync(BrokerHeartbeatInput input, CancellationToken ct = default);

    /// <summary>
    /// Apply a replicated transaction commit/abort marker to the leader's partition logs (#60 Inc7):
    /// append a control batch for each partition this broker leads and record it in the transaction
    /// index. Returns <see cref="ClusterRpcStatus.NotLeaderForPartition"/> if this broker does not lead
    /// a targeted partition (mirrors the Kafka-wire WriteTxnMarkers handler).
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyWriteTxnMarkersAsync(WriteTxnMarkersRequestPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Take a departing broker's partition leaderships away (#180). Returns the partitions it
    /// still leads — empty when everything moved — and <see cref="ClusterRpcStatus.NotController"/>
    /// when this broker is not the controller, so the caller retries against the real one.
    /// </summary>
    ValueTask<ControlledShutdownResponsePayload> ApplyControlledShutdownAsync(
        ControlledShutdownPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Create a topic another broker was asked for (#207). <see cref="ClusterRpcStatus.NotController"/> when this
    /// broker is not the controller, so the caller asks the real one.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyCreateTopicAsync(CreateTopicPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Give a topic the partitions another broker was asked for (#321). <see cref="ClusterRpcStatus.NotController"/>
    /// when this broker is not the controller, so the caller asks the real one.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyCreatePartitionsAsync(CreatePartitionsPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Delete a topic another broker was asked to delete. <see cref="ClusterRpcStatus.NotController"/> when this
    /// broker is not the controller, so the caller asks the real one.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyDeleteTopicAsync(DeleteTopicPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Elect the leader of a partition another broker was asked to have elected (#297).
    /// <see cref="ClusterRpcStatus.NotController"/> when this broker is not the controller.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyElectLeaderAsync(ElectLeaderPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Answer a partition leader's question about a partition of a transaction this broker coordinates (#197).
    /// <c>NotCoordinator</c> when it coordinates the transactional id no longer, so the leader asks the real one.
    /// </summary>
    ValueTask<Kuestenlogik.Surgewave.Coordination.Transactions.TxnErrorStatus> VerifyTxnPartitionAsync(
        VerifyTxnPartitionPayload payload, CancellationToken ct = default);

    /// <summary>
    /// Answer a request about a share partition's state this broker is the share coordinator of (#228). NotCoordinator
    /// when it is not, so the caller asks the real one.
    /// </summary>
    ValueTask<ShareStateResponsePayload> ShareStateAsync(ShareStatePayload payload, CancellationToken ct = default);

    /// <summary>
    /// Change a group's config in the metadata log (#228); only the controller can. NotController when this broker
    /// is not it, so the caller asks the real one.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyGroupConfigAsync(GroupConfigPayload payload, CancellationToken ct = default);

    /// <summary>
    /// The quorum of the metadata log as this node knows it where it leads (#340);
    /// <see cref="ClusterRpcStatus.NotController"/> where it does not.
    /// </summary>
    ValueTask<DescribeQuorumResponsePayload> DescribeQuorumAsync(CancellationToken ct = default);

    /// <summary>
    /// Makes a change of the metadata log's voters where this node leads the log (#341); a node that does not says so.
    /// </summary>
    ValueTask<VoterChangeResponsePayload> ChangeVoterAsync(VoterChangePayload payload, CancellationToken ct = default);

    /// <summary>
    /// Change a topic's config in the metadata log (#119); only the controller can. NotController when this broker is
    /// not it, so the caller asks the real one.
    /// </summary>
    ValueTask<ClusterRpcStatus> ApplyTopicConfigAsync(TopicConfigChangePayload payload, CancellationToken ct = default);

    /// <summary>
    /// Append a share group's undeliverable records to a partition of its dead letter topic this broker leads (#193),
    /// answered once the in-sync replicas have them. NotLeaderForPartition when it does not lead the partition.
    /// </summary>
    ValueTask<ClusterRpcStatus> AppendDeadLettersAsync(DeadLettersPayload payload, CancellationToken ct = default);

    /// <summary>The offsets of those of the partitions this broker leads (#299).</summary>
    IReadOnlyList<KeyValuePair<TopicPartition, PartitionOffsets>> LeaderOffsets(LeaderOffsetsPayload payload);

    /// <summary>
    /// Append what a client of a payload protocol published on another broker to a partition this broker leads (#335).
    /// NotLeaderForPartition when it does not lead the partition; it never asks on.
    /// </summary>
    ValueTask<ForwardRecordsResponsePayload> AppendForwardedAsync(ForwardRecordsPayload payload, CancellationToken ct = default);
}
