namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Time windows specification for joins.
/// </summary>
public sealed class JoinWindows : Windows
{
    private readonly long _beforeMs;
    private readonly long _afterMs;

    /// <inheritdoc/>
    public override long Size => _beforeMs + _afterMs;

    /// <summary>Milliseconds the other record may be older.</summary>
    public long BeforeMs => _beforeMs;

    /// <summary>Milliseconds the other record may be newer.</summary>
    public long AfterMs => _afterMs;

    private JoinWindows(TimeSpan timeDifference)
    {
        _beforeMs = (long)timeDifference.TotalMilliseconds;
        _afterMs = (long)timeDifference.TotalMilliseconds;
    }

    /// <summary>Joins records whose times differ by no more than this.</summary>
    public static JoinWindows Of(TimeSpan timeDifference) => new(timeDifference);

    /// <summary>Sets how much older the other record may be.</summary>
    public JoinWindows Before(TimeSpan before)
    {
        return new JoinWindows(TimeSpan.FromMilliseconds(_afterMs))
        {
            GracePeriod = GracePeriod
        };
    }

    /// <summary>Sets how much newer the other record may be.</summary>
    public JoinWindows After(TimeSpan after)
    {
        return new JoinWindows(TimeSpan.FromMilliseconds(_beforeMs))
        {
            GracePeriod = GracePeriod
        };
    }

    /// <summary>Sets how long after its end a window still takes records.</summary>
    public JoinWindows Grace(TimeSpan gracePeriod)
    {
        GracePeriod = gracePeriod;
        return this;
    }

    /// <inheritdoc/>
    public override IEnumerable<Window> WindowsFor(long timestamp)
    {
        yield return new Window(timestamp - _beforeMs, timestamp + _afterMs);
    }
}
