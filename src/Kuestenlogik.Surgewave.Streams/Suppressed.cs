namespace Kuestenlogik.Surgewave.Streams;

/// <summary>
/// Suppression configuration for windowed aggregations.
/// </summary>
public sealed class Suppressed<TKey>
{
    /// <summary>How long results are held back; null for no limit.</summary>
    public TimeSpan? BufferTime { get; private init; }

    /// <summary>How many bytes of results are held back; null for no limit.</summary>
    public long? BufferSize { get; private init; }

    /// <summary>Whether results are held back until their window is closed.</summary>
    public bool UntilWindowCloses { get; private init; }

    private Suppressed() { }

    /// <summary>Holds results back for a time.</summary>
    public static Suppressed<TKey> UntilTimeLimit(TimeSpan duration, long maxBytes)
    {
        return new Suppressed<TKey>
        {
            BufferTime = duration,
            BufferSize = maxBytes,
            UntilWindowCloses = false
        };
    }

    /// <summary>Holds results back until their window is closed.</summary>
    public static Suppressed<TKey> UntilWindowClose(TimeSpan gracePeriod)
    {
        return new Suppressed<TKey>
        {
            BufferTime = gracePeriod,
            UntilWindowCloses = true
        };
    }
}
