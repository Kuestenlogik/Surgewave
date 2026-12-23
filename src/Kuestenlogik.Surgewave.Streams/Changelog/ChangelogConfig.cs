namespace Kuestenlogik.Surgewave.Streams.Changelog;

/// <summary>
/// Configuration for changelog-backed state stores.
/// </summary>
public sealed class ChangelogConfig
{
    /// <summary>
    /// Whether changelog logging is enabled for the store.
    /// </summary>
    public bool Enabled { get; init; } = true;

    /// <summary>
    /// Whether the changelog topic should be compacted.
    /// </summary>
    public bool Compacted { get; init; } = true;

    /// <summary>
    /// Retention period for the changelog topic.
    /// </summary>
    public TimeSpan? Retention { get; init; }

    /// <summary>
    /// The cleanup policy for the changelog topic.
    /// </summary>
    public CleanupPolicy CleanupPolicy { get; init; } = CleanupPolicy.Compact;

    /// <summary>A changelog with the usual settings.</summary>
    public static ChangelogConfig Default => new();

    /// <summary>No changelog.</summary>
    public static ChangelogConfig Disabled => new() { Enabled = false };
}

/// <summary>
/// Cleanup policy for changelog topics.
/// </summary>
public enum CleanupPolicy
{
    /// <summary>The newest record of each key is kept.</summary>
    Compact,

    /// <summary>Old records are deleted.</summary>
    Delete,

    /// <summary>The newest record of each key is kept until it is old.</summary>
    CompactAndDelete
}
