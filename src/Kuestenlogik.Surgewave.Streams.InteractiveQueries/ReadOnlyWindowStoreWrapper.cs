using Kuestenlogik.Surgewave.Streams.Windows;

namespace Kuestenlogik.Surgewave.Streams.InteractiveQueries;

/// <summary>
/// Read-only wrapper for window stores used by Interactive Queries.
/// </summary>
public sealed class ReadOnlyWindowStoreWrapper<TKey, TValue>
    where TKey : notnull
{
    private readonly IWindowStore<TKey, TValue> _inner;

    internal ReadOnlyWindowStoreWrapper(IWindowStore<TKey, TValue> inner)
    {
        _inner = inner;
    }

    /// <summary>
    /// The value of the key in the window that starts at the given time, or the default if there is none.
    /// </summary>
    public TValue? Fetch(TKey key, long windowStartMs) => _inner.Fetch(key, windowStartMs);

    /// <summary>The values of the key in the windows that start in the given range of time.</summary>
    public IEnumerable<KeyValue<Windowed<TKey>, TValue>> Fetch(TKey key, long timeFrom, long timeTo)
        => _inner.Fetch(key, timeFrom, timeTo);

    /// <summary>The values of all keys in the windows that start in the given range of time.</summary>
    public IEnumerable<KeyValue<Windowed<TKey>, TValue>> FetchAll(long timeFrom, long timeTo)
        => _inner.FetchAll(timeFrom, timeTo);
}
