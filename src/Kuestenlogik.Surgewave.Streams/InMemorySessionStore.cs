using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Streams.Windows;

namespace Kuestenlogik.Surgewave.Streams;

/// <summary>
/// In-memory session store implementation.
/// </summary>
public sealed class InMemorySessionStore<TKey, TValue> : ISessionStore<TKey, TValue>
    where TKey : notnull
{
    private readonly ConcurrentDictionary<(TKey Key, long Start, long End), TValue> _store = new();
    private readonly TimeSpan _retentionPeriod;
    private ProcessorContext? _context;

    /// <inheritdoc/>
    public string Name { get; }

    /// <inheritdoc/>
    public bool Persistent => false;

    /// <summary>Creates the in-memory session store.</summary>
    public InMemorySessionStore(string name, TimeSpan retentionPeriod)
    {
        Name = name;
        _retentionPeriod = retentionPeriod;
    }

    /// <inheritdoc/>
    public void Init(ProcessorContext context) => _context = context;

    /// <inheritdoc/>
    public void Put(Windowed<TKey> sessionKey, TValue value)
    {
        _store[(sessionKey.Key, sessionKey.Window.StartMs, sessionKey.Window.EndMs)] = value;
        ExpireOldSessions();
    }

    /// <inheritdoc/>
    public TValue? FetchSession(TKey key, long earliestSessionEndTime, long latestSessionStartTime)
    {
        var session = _store
            .Where(kv => EqualityComparer<TKey>.Default.Equals(kv.Key.Key, key) &&
                         kv.Key.End >= earliestSessionEndTime &&
                         kv.Key.Start <= latestSessionStartTime)
            .FirstOrDefault();

        return session.Key.Key != null ? session.Value : default;
    }

    /// <inheritdoc/>
    public IEnumerable<KeyValue<Windowed<TKey>, TValue>> FindSessions(TKey key, long earliestSessionEndTime, long latestSessionStartTime)
    {
        return _store
            .Where(kv => EqualityComparer<TKey>.Default.Equals(kv.Key.Key, key) &&
                         kv.Key.End >= earliestSessionEndTime &&
                         kv.Key.Start <= latestSessionStartTime)
            .Select(kv => new KeyValue<Windowed<TKey>, TValue>(
                new Windowed<TKey>(kv.Key.Key, new Window(kv.Key.Start, kv.Key.End)),
                kv.Value));
    }

    /// <inheritdoc/>
    public void Remove(Windowed<TKey> sessionKey)
    {
        _store.TryRemove((sessionKey.Key, sessionKey.Window.StartMs, sessionKey.Window.EndMs), out _);
    }

    private void ExpireOldSessions()
    {
        var cutoff = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - (long)_retentionPeriod.TotalMilliseconds;
        foreach (var key in _store.Keys)
        {
            if (key.End < cutoff)
            {
                _store.TryRemove(key, out _);
            }
        }
    }

    /// <inheritdoc/>
    public void Flush() { }

    /// <inheritdoc/>
    public void Close() => _store.Clear();

    /// <inheritdoc/>
    public void Dispose() => Close();
}
