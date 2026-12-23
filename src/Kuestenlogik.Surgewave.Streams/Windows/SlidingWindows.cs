namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Sliding windows (for joins).
/// </summary>
public sealed class SlidingWindows : Windows
{
    private readonly long _timeDifferenceMs;

    /// <inheritdoc/>
    public override long Size => _timeDifferenceMs;

    private SlidingWindows(TimeSpan timeDifference)
    {
        _timeDifferenceMs = (long)timeDifference.TotalMilliseconds;
    }

    /// <summary>Windows of records whose times differ by no more than this.</summary>
    public static SlidingWindows WithTimeDifference(TimeSpan timeDifference) => new(timeDifference);

    /// <summary>Sets how long after its end a window still takes records.</summary>
    public SlidingWindows Grace(TimeSpan gracePeriod)
    {
        GracePeriod = gracePeriod;
        return this;
    }

    /// <inheritdoc/>
    public override IEnumerable<Window> WindowsFor(long timestamp)
    {
        // Sliding windows create a unique window for each event
        yield return new Window(timestamp - _timeDifferenceMs, timestamp + _timeDifferenceMs);
    }
}
