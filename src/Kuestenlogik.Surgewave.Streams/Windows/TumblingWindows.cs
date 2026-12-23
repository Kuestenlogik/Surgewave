namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Tumbling (fixed-size, non-overlapping) windows.
/// </summary>
public sealed class TumblingWindows : Windows
{
    private readonly long _sizeMs;

    /// <inheritdoc/>
    public override long Size => _sizeMs;

    private TumblingWindows(TimeSpan size)
    {
        _sizeMs = (long)size.TotalMilliseconds;
    }

    /// <summary>Windows of a size, one after the other.</summary>
    public static TumblingWindows Of(TimeSpan size) => new(size);

    /// <summary>Sets how long after its end a window still takes records.</summary>
    public TumblingWindows Grace(TimeSpan gracePeriod)
    {
        GracePeriod = gracePeriod;
        return this;
    }

    /// <inheritdoc/>
    public override IEnumerable<Window> WindowsFor(long timestamp)
    {
        var windowStart = timestamp - (timestamp % _sizeMs);
        yield return new Window(windowStart, windowStart + _sizeMs);
    }
}
