using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// Tracks the replication state of a partition across the cluster.
/// </summary>
public sealed class PartitionState
{
    /// <summary>The partition the state is about.</summary>
    public required TopicPartition TopicPartition { get; init; }

    /// <summary>
    /// Current leader broker ID. -1 if no leader.
    /// </summary>
    public int LeaderBrokerId { get; set; } = -1;

    /// <summary>
    /// Current leader epoch (increments on each election).
    /// </summary>
    public int LeaderEpoch { get; set; }

    /// <summary>
    /// All assigned replicas for this partition (ordered by preference).
    /// </summary>
    public List<int> Replicas { get; init; } = [];

    /// <summary>
    /// In-Sync Replicas - replicas that are caught up with the leader.
    /// </summary>
    public List<int> Isr { get; init; } = [];

    /// <summary>
    /// The replicas a reassignment under way brings in (#249): part of <see cref="Replicas"/> already, and the
    /// reassignment is done once all of them are in sync. Empty without one.
    /// </summary>
    public List<int> AddingReplicas { get; init; } = [];

    /// <summary>
    /// The replicas a reassignment under way takes out (#249): part of <see cref="Replicas"/> until it is done.
    /// </summary>
    public List<int> RemovingReplicas { get; init; } = [];

    /// <summary>Whether the partition's replicas are being moved.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public bool IsReassigning => AddingReplicas.Count > 0 || RemovingReplicas.Count > 0;

    /// <summary>
    /// Offline replicas.
    /// </summary>
    public List<int> OfflineReplicas { get; init; } = [];

    /// <summary>
    /// The preferred leader (first in replica list).
    /// </summary>
    public int PreferredLeader => Replicas.Count > 0 ? Replicas[0] : -1;

    /// <summary>
    /// Whether leader election is needed.
    /// </summary>
    public bool NeedsElection => LeaderBrokerId == -1 || !Isr.Contains(LeaderBrokerId);

    /// <summary>
    /// Minimum ISR count required for writes (from topic config).
    /// </summary>
    public int MinInSyncReplicas { get; set; } = 1;

    /// <summary>
    /// Whether there are enough ISR for writes.
    /// </summary>
    public bool HasMinIsr => Isr.Count >= MinInSyncReplicas;

    /// <summary>
    /// High watermark - highest offset acknowledged by all ISR.
    /// </summary>
    public long HighWatermark
    {
        get => Volatile.Read(ref _highWatermark);
        set => Volatile.Write(ref _highWatermark, value);
    }

    private long _highWatermark;

    /// <summary>
    /// Advances the high watermark to <paramref name="candidate"/> if that is higher, and reports
    /// whether it moved. Several follower fetches recompute the watermark concurrently, and a
    /// read-compare-write would let a lower value from a slower thread land last — the watermark
    /// must never go backwards, because consumers and produce waiters both treat it as durable.
    /// </summary>
    public bool TryAdvanceHighWatermark(long candidate)
    {
        while (true)
        {
            var current = Volatile.Read(ref _highWatermark);
            if (candidate <= current)
                return false;

            if (Interlocked.CompareExchange(ref _highWatermark, candidate, current) == current)
                return true;
        }
    }

    /// <summary>
    /// Log start offset - earliest available offset.
    /// </summary>
    public long LogStartOffset { get; set; }
}
