namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Session windows (gap-based).
/// </summary>
public sealed class SessionWindows : Windows
{
    private readonly long _inactivityGapMs;

    /// <inheritdoc/>
    public override long Size => _inactivityGapMs;

    /// <summary>Milliseconds without a record after which a session ends.</summary>
    public long InactivityGap => _inactivityGapMs;

    private SessionWindows(TimeSpan inactivityGap)
    {
        _inactivityGapMs = (long)inactivityGap.TotalMilliseconds;
    }

    /// <summary>Sessions that end after a time without a record.</summary>
    public static SessionWindows With(TimeSpan inactivityGap) => new(inactivityGap);

    /// <summary>Sets how long after its end a window still takes records.</summary>
    public SessionWindows Grace(TimeSpan gracePeriod)
    {
        GracePeriod = gracePeriod;
        return this;
    }

    /// <inheritdoc/>
    public override IEnumerable<Window> WindowsFor(long timestamp)
    {
        // Session windows are dynamic, so we return a point window
        // The actual session window is computed by the session store
        yield return new Window(timestamp, timestamp);
    }
}
