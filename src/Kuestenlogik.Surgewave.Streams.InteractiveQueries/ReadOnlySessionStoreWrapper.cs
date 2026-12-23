using Kuestenlogik.Surgewave.Streams.Windows;

namespace Kuestenlogik.Surgewave.Streams.InteractiveQueries;

/// <summary>
/// Read-only wrapper for session stores used by Interactive Queries.
/// </summary>
public sealed class ReadOnlySessionStoreWrapper<TKey, TValue>
    where TKey : notnull
{
    private readonly ISessionStore<TKey, TValue> _inner;

    internal ReadOnlySessionStoreWrapper(ISessionStore<TKey, TValue> inner)
    {
        _inner = inner;
    }

    /// <summary>The sessions of the key that overlap the given range of time.</summary>
    public IEnumerable<KeyValue<Windowed<TKey>, TValue>> FindSessions(
        TKey key, long earliestSessionEndTime, long latestSessionStartTime)
        => _inner.FindSessions(key, earliestSessionEndTime, latestSessionStartTime);

    /// <summary>
    /// The value of the session of the key in the given range of time, or the default if there is none.
    /// </summary>
    public TValue? FetchSession(TKey key, long earliestSessionEndTime, long latestSessionStartTime)
        => _inner.FetchSession(key, earliestSessionEndTime, latestSessionStartTime);
}
