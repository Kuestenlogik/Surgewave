namespace Kuestenlogik.Surgewave.Streams.Windows;

/// <summary>
/// Time window definition.
/// </summary>
public readonly record struct Window(long StartMs, long EndMs)
{
    /// <summary>How long the window is.</summary>
    public TimeSpan Duration => TimeSpan.FromMilliseconds(EndMs - StartMs);
}
