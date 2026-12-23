namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Retention policy configuration for log cleanup
/// </summary>
public sealed record RetentionPolicy
{
    /// <summary>
    /// Retention period in hours. Segments older than this will be deleted.
    /// Set to -1 for unlimited time-based retention.
    /// </summary>
    public int RetentionHours { get; init; } = 168; // 7 days default

    /// <summary>
    /// Retention period in milliseconds, in place of <see cref="RetentionHours"/>; negative for unlimited, null where the
    /// hours count.
    /// </summary>
    public long? RetentionMs { get; init; }

    /// <summary>
    /// Whether the segment that is written to is closed once its newest record is older than the retention, so that the next
    /// run can delete it. Without it the records of a topic with little traffic stay until their segment is full.
    /// </summary>
    public bool ClosesExpiredSegment { get; init; }

    /// <summary>
    /// Maximum total log size in bytes per partition.
    /// Set to -1 for unlimited size-based retention.
    /// </summary>
    public long RetentionBytes { get; init; } = -1;

    /// <summary>
    /// Minimum number of segments to always keep, regardless of retention policy.
    /// Must be at least 1 to keep the active segment.
    /// </summary>
    public int MinSegmentsToKeep { get; init; } = 1;

    /// <summary>The retention that applies where none is configured.</summary>
    public static RetentionPolicy Default => new();

    /// <summary>Keeps everything.</summary>
    public static RetentionPolicy Unlimited => new() { RetentionHours = -1, RetentionBytes = -1 };
}
