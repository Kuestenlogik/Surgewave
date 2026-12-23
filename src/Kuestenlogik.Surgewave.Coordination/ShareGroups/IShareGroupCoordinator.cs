namespace Kuestenlogik.Surgewave.Coordination.ShareGroups;

/// <summary>
/// Protocol-neutral contract for the share-group coordinator's wire-API surface (KIP-932):
/// membership (Heartbeat/Describe), the data plane (ShareFetch/ShareAcknowledge) and the offset
/// admin (DescribeShareGroupOffsets/AlterShareGroupOffsets/DeleteShareGroupOffsets). The Kafka DTO
/// conversion + wire envelope live in the <c>ShareGroupApiHandler</c> adapter, so the coordinator
/// references no Kafka type (#59). Non-wire helpers (SweepStaleMembers, SetShareGroupConfig) stay
/// concrete and are intentionally not part of this contract.
/// </summary>
public interface IShareGroupCoordinator
{
    /// <summary>Lets a member join, stay in or leave a share group, and gives it its assignment.</summary>
    Task<ShareGroupHeartbeatResult> HeartbeatAsync(ShareGroupHeartbeatCommand request, CancellationToken cancellationToken);

    /// <summary>Describes the given share groups with their members.</summary>
    IReadOnlyList<ShareGroupDescription> Describe(IReadOnlyList<string> groupIds);

    /// <summary>Fetches records for a member and holds them for it until they are acknowledged.</summary>
    Task<ShareFetchResult> ShareFetchAsync(ShareFetchCommand request, CancellationToken cancellationToken);

    /// <summary>Acknowledges records without fetching new ones.</summary>
    Task<ShareAcknowledgeResult> ShareAcknowledgeAsync(ShareAcknowledgeCommand request, CancellationToken cancellationToken);

    /// <summary>Reads where share groups stand in their partitions.</summary>
    Task<DescribeShareOffsetsResult> DescribeOffsetsAsync(DescribeShareOffsetsCommand request, CancellationToken cancellationToken);

    /// <summary>Sets where a share group goes on. The group must have no members.</summary>
    Task<AlterShareOffsetsResult> AlterOffsetsAsync(AlterShareOffsetsCommand request, CancellationToken cancellationToken);

    /// <summary>Deletes what a share group has stored about the given topics. The group must have no members.</summary>
    Task<DeleteShareOffsetsResult> DeleteOffsetsAsync(DeleteShareOffsetsCommand request, CancellationToken cancellationToken);
}
