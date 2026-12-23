namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Base class for window specifications.
/// </summary>
public abstract class Windows
{
    /// <summary>Size of a window in milliseconds.</summary>
    public abstract long Size { get; }

    /// <summary>How long after its end a window still takes records.</summary>
    public TimeSpan GracePeriod { get; protected set; } = TimeSpan.Zero;

    /// <summary>The windows a time falls into.</summary>
    public abstract IEnumerable<Window> WindowsFor(long timestamp);
}
