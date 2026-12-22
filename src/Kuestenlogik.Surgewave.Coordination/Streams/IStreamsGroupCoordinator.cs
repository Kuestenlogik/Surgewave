using Kuestenlogik.Surgewave.Coordination.Consumer;

namespace Kuestenlogik.Surgewave.Coordination.Streams;

/// <summary>
/// Protocol-neutral contract for the KIP-1071 streams-group coordinator. Speaks
/// domain command/result records — no Kafka wire DTOs — so the Kafka adapter can live
/// in the protocol plugin while the implementation stays in the broker engine (#59).
/// </summary>
public interface IStreamsGroupCoordinator
{
    /// <summary>
    /// Processes a streams-group member heartbeat (join / steady-state / leave, driven by
    /// <see cref="StreamsHeartbeatCommand.MemberEpoch"/>) and returns the member's assignment,
    /// once the group's changes are durable.
    /// </summary>
    Task<StreamsHeartbeatResult> HeartbeatAsync(StreamsHeartbeatCommand command, CancellationToken cancellationToken);

    /// <summary>
    /// Describes the requested streams groups; unknown group ids come back with
    /// <see cref="StreamsGroupErrorStatus.GroupNotFound"/>.
    /// </summary>
    IReadOnlyList<StreamsGroupDescription> Describe(IReadOnlyList<string> groupIds);

    /// <summary>Takes the description of a group's topology from one of its members (KIP-1331).</summary>
    StreamsTopologyDescriptionResult UpdateTopologyDescription(StreamsTopologyDescriptionCommand command);

    /// <summary>
    /// Lists the streams groups, as ListGroups reports them next to the other ones; an empty or null
    /// <paramref name="statesFilter"/> lists all.
    /// </summary>
    IReadOnlyList<GroupListing> ListGroups(IReadOnlyList<string>? statesFilter);

    /// <summary>
    /// Fences an offset commit of a streams group. <see cref="ConsumerGroupFenceStatus.NotAV2Group"/> when the group is
    /// not a streams group.
    /// </summary>
    ConsumerGroupFenceStatus ValidateMemberForOffsetOperation(string groupId, string? memberId, int memberEpoch);

    /// <summary>
    /// Whether a member that commits with an epoch it had before may still do so for this partition: it has had a task
    /// that reads the partition since then.
    /// </summary>
    bool IsPartitionAssignmentValid(string groupId, string? memberId, int memberEpoch, string topic, int partition);

    /// <summary>
    /// Evicts members whose heartbeat has expired, and those that did not give a task up in time. Background
    /// maintenance; no wire concern.
    /// </summary>
    Task SweepStaleMembersAsync(CancellationToken cancellationToken);

    /// <summary>Whether the group has members and its topology reads the topic: its offsets are not deleted then (KIP-496).</summary>
    bool IsSubscribedTo(string groupId, string topic);

    /// <summary>
    /// Removes a group without members, and its records; <see cref="ConsumerGroupErrorStatus.NonEmptyGroup"/> with
    /// members, null when it is not a streams group.
    /// </summary>
    Task<ConsumerGroupErrorStatus?> DeleteGroupAsync(string groupId, CancellationToken cancellationToken);
}
