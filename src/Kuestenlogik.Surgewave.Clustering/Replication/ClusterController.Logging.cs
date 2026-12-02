using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// LoggerMessage declarations for ClusterController.
/// </summary>
public sealed partial class ClusterController
{
    [LoggerMessage(Level = LogLevel.Information, Message = "Discovered broker {BrokerId} at {Host}:{Port}")]
    private partial void LogDiscoveredBroker(int brokerId, string host, int port);

    [LoggerMessage(Level = LogLevel.Information, Message = "This broker ({BrokerId}) became controller (epoch={Epoch})")]
    private partial void LogBecameController(int brokerId, int epoch);

    [LoggerMessage(Level = LogLevel.Information, Message = "Controller elected: broker {BrokerId}")]
    private partial void LogControllerElected(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Not controller, cannot perform {Operation}")]
    private partial void LogNotController(string operation);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error in controller loop")]
    private partial void LogControllerLoopError(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Topic {Topic} is not created: replication factor {ReplicationFactor} asked for, {Brokers} broker(s) in the cluster")]
    private partial void LogReplicationFactorExceedsBrokers(string topic, short replicationFactor, int brokers);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Topic {Topic} is not placed: the cluster has no broker that is not fenced to lead it")]
    private partial void LogNoBrokersAvailable(string topic);

    [LoggerMessage(Level = LogLevel.Information, Message = "Partition {Topic}-{Partition} assigned to replicas [{Replicas}]")]
    private partial void LogPartitionAssigned(string topic, int partition, string replicas);

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Topic} created with {Partitions} partitions and replication factor {ReplicationFactor}")]
    private partial void LogTopicCreated(string topic, int partitions, short replicationFactor);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Partition {Topic}-{Partition} not found")]
    private partial void LogPartitionNotFound(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "Applied ISR update for {Topic}-{Partition} from leader {LeaderId}: ISR=[{Isr}]")]
    private partial void LogIsrUpdateApplied(string topic, int partition, int leaderId, string isr);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejecting stale ISR update for {Topic}-{Partition}: leaderEpoch {RequestEpoch} < current {CurrentEpoch}")]
    private partial void LogStaleIsrUpdate(string topic, int partition, int requestEpoch, int currentEpoch);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Unclean leader election for {Topic}-{Partition}: new leader {NewLeader}")]
    private partial void LogUncleanLeaderElection(string topic, int partition, int newLeader);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "{Topic}-{Partition} is left without a leader: broker {BrokerId} was its last in-sync replica, and the topic does not allow an unclean election (unclean.leader.election.enable)")]
    private partial void LogLeftWithoutLeader(string topic, int partition, int brokerId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Giving up the hand-over of the partitions this broker leads ({Count} in all): a leadership decision did not commit, and the next would not either")]
    private partial void LogHandoversGivenUp(int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No replicas available for {Topic}-{Partition}")]
    private partial void LogNoReplicasAvailable(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "Leader elected for {Topic}-{Partition}: {OldLeader} -> {NewLeader} (epoch={Epoch})")]
    private partial void LogLeaderElected(string topic, int partition, int oldLeader, int newLeader, int epoch);

    [LoggerMessage(Level = LogLevel.Information, Message = "Leader imbalance detected: {Count} partitions not on preferred leader")]
    private partial void LogLeaderImbalanceDetected(int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Broker {BrokerId} failure detected via heartbeat")]
    private partial void LogBrokerFailureDetected(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Controller broker {BrokerId} failed, attempting re-election")]
    private partial void LogControllerFailed(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stepped down as controller: broker {BrokerId} holds the role now")]
    private partial void LogSteppedDownAsController(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Removed broker {BrokerId} from ISR for {Topic}-{Partition}")]
    private partial void LogRemovedFromIsr(string topic, int partition, int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Leader broker {BrokerId} failed for {Topic}-{Partition}, electing new leader")]
    private partial void LogLeaderFailedForPartition(string topic, int partition, int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} failure handled, {AffectedCount} partitions affected")]
    private partial void LogBrokerFailureHandled(int brokerId, int affectedCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} recovery detected")]
    private partial void LogBrokerRecoveryDetected(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Raft consensus mode enabled")]
    private partial void LogRaftModeEnabled();

    [LoggerMessage(Level = LogLevel.Information, Message = "Became Raft leader, now controller (brokerId={BrokerId}, epoch={Epoch})")]
    private partial void LogBecameRaftLeader(int brokerId, int epoch);

    [LoggerMessage(Level = LogLevel.Information, Message = "Lost Raft leadership, new leader is {LeaderId}")]
    private partial void LogLostRaftLeadership(int leaderId);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error following the Raft leadership")]
    private partial void LogRaftLeadershipError(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "{CommandType} proposed at index {Index} did not commit: not in time, or another leader's entry took its place")]
    private partial void LogRaftCommitTimeout(string commandType, long index);

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic {Topic} was not created while the controller changed; asking the next one")]
    private partial void LogTopicCreationAsksNextController(string topic);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} registered via Raft at {Host}:{Port}")]
    private partial void LogBrokerRegisteredViaRaft(int brokerId, string host, int port);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The controller no longer reaches a majority of the voters and has stepped down")]
    private partial void LogControllerIsolationDetected();

    // Graceful shutdown logging
    [LoggerMessage(Level = LogLevel.Information, Message = "Graceful shutdown started for broker {BrokerId}")]
    private partial void LogGracefulShutdownStarted(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Transferring leadership for {Count} partitions")]
    private partial void LogTransferringPartitionLeadership(int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "Partition {Topic}-{Partition} leadership transferred to broker {NewLeader}")]
    private partial void LogPartitionLeadershipTransferred(string topic, int partition, int newLeader);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No eligible leader in ISR for {Topic}-{Partition}")]
    private partial void LogNoEligibleLeaderForPartition(string topic, int partition);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Raft leadership transfer failed or timed out")]
    private partial void LogRaftLeadershipTransferFailed();

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker removal will be detected via heartbeat timeout")]
    private partial void LogBrokerRemovalWillBeDetected();

    [LoggerMessage(Level = LogLevel.Information, Message = "Controller removal will be handled by new Raft leader")]
    private partial void LogControllerRemovalViaNewLeader();

    [LoggerMessage(Level = LogLevel.Information, Message = "Graceful shutdown completed for broker {BrokerId} (success={Success})")]
    private partial void LogGracefulShutdownCompleted(int brokerId, bool success);

    // Auto-rebalancing logging
    [LoggerMessage(Level = LogLevel.Debug, Message = "Rebalance skipped: {Count} active reassignments in progress")]
    private partial void LogRebalanceSkippedActiveReassignments(int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "Cluster imbalance detected: state={State}, leaderImbalance={LeaderImbalance:F3}, replicaImbalance={ReplicaImbalance:F3}")]
    private partial void LogClusterImbalanceDetected(string state, double leaderImbalance, double replicaImbalance);

    [LoggerMessage(Level = LogLevel.Information, Message = "Executing rebalance plan: {LeaderElections} leader elections, {Reassignments} replica reassignments")]
    private partial void LogExecutingRebalancePlan(int leaderElections, int reassignments);

    [LoggerMessage(Level = LogLevel.Information, Message = "Triggering automatic rebalance after broker {BrokerId} failure")]
    private partial void LogTriggeringRebalanceAfterFailure(int brokerId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Triggering automatic rebalance after broker {BrokerId} recovery")]
    private partial void LogTriggeringRebalanceAfterRecovery(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Refused to remove broker {BrokerId}: a controller cannot remove itself while it is the active one")]
    private partial void LogRemoveSelfRefused(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Refused to remove broker {BrokerId}: no such broker is known, so the entry would commit and do nothing")]
    private partial void LogRemoveUnknownRefused(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Controlled shutdown for broker {BrokerId} went unanswered — the controller was unreachable or refused, so its partitions move only once the heartbeat times out")]
    private partial void LogControlledShutdownUnanswered(int brokerId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Controlled shutdown left {Remaining} partition(s) with this broker — no in-sync successor for them")]
    private partial void LogControlledShutdownIncomplete(int remaining);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Controlled shutdown requested by broker {BrokerId}: moving its partition leaderships")]
    private partial void LogControlledShutdownRequested(int brokerId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Controlled shutdown for broker {BrokerId} done, {StillLed} partition(s) left with it")]
    private partial void LogControlledShutdownCompleted(int brokerId, int stillLed);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Could not hand {Topic}-{Partition} to broker {NewLeaderId}: the ISR had a successor but the election did not happen — this broker is not the controller, or the decision did not commit")]
    private partial void LogLeadershipHandoverFailed(string topic, int partition, int newLeaderId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Handover to broker {SuccessorId} confirmed: it holds the metadata log up to index {Index}")]
    private partial void LogHandoverConfirmed(int successorId, long index);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Handover to broker {SuccessorId} left unconfirmed: it did not acknowledge the leadership decision before the shutdown budget ran out, so it may not know it is the leader")]
    private partial void LogHandoverNotConfirmed(int successorId);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Broker {BrokerId} reports its log directory offline: moving its partitions to in-sync replicas elsewhere")]
    private partial void LogMovingOffOfflineLogDir(int brokerId);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Moved the partitions of broker {BrokerId} off its offline log directory, {StillLed} partition(s) left with it — no eligible in-sync successor for them")]
    private partial void LogMovedOffOfflineLogDir(int brokerId, int stillLed);

    [LoggerMessage(Level = LogLevel.Error, Message = "Moving the partitions of broker {BrokerId} off its offline log directory failed")]
    private partial void LogOfflineLogDirHandlingFailed(Exception ex, int brokerId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Topic}-{Partition} is led by broker {BrokerId}, which is fenced: electing another in-sync replica")]
    private partial void LogLeaderFencedForPartition(string topic, int partition, int brokerId);

    [LoggerMessage(Level = LogLevel.Error, Message = "Moving the leaderships of the fenced broker {BrokerId} failed")]
    private partial void LogFencedBrokerHandlingFailed(Exception ex, int brokerId);
}
