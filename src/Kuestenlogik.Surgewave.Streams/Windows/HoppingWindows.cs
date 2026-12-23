namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Hopping (fixed-size, overlapping) windows.
/// </summary>
public sealed class HoppingWindows : Windows
{
    private readonly long _sizeMs;
    private readonly long _advanceMs;

    /// <inheritdoc/>
    public override long Size => _sizeMs;

    /// <summary>Milliseconds from the start of one window to the next.</summary>
    public long Advance => _advanceMs;

    private HoppingWindows(TimeSpan size, TimeSpan advance)
    {
        _sizeMs = (long)size.TotalMilliseconds;
        _advanceMs = (long)advance.TotalMilliseconds;
    }

    /// <summary>Windows of a size, one after the other.</summary>
    public static HoppingWindows Of(TimeSpan size) => new(size, size);

    /// <summary>Sets the time from the start of one window to the next.</summary>
    public HoppingWindows AdvanceBy(TimeSpan advance)
    {
        return new HoppingWindows(TimeSpan.FromMilliseconds(_sizeMs), advance)
        {
            GracePeriod = GracePeriod
        };
    }

    /// <summary>Sets how long after its end a window still takes records.</summary>
    public HoppingWindows Grace(TimeSpan gracePeriod)
    {
        GracePeriod = gracePeriod;
        return this;
    }

    /// <inheritdoc/>
    public override IEnumerable<Window> WindowsFor(long timestamp)
    {
        // Calculate all windows that contain this timestamp
        var windowStart = timestamp - (timestamp % _advanceMs);

        // Go back to find all windows that could contain this timestamp
        var earliestWindowStart = Math.Max(0, windowStart - _sizeMs + _advanceMs);

        for (var start = earliestWindowStart; start <= windowStart; start += _advanceMs)
        {
            if (timestamp >= start && timestamp < start + _sizeMs)
            {
                yield return new Window(start, start + _sizeMs);
            }
        }
    }
}
