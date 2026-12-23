namespace Kuestenlogik.Surgewave.Streams.InteractiveQueries;

/// <summary>
/// Read-only wrapper for key-value stores used by Interactive Queries.
/// </summary>
public sealed class ReadOnlyKeyValueStoreWrapper<TKey, TValue>
    where TKey : notnull
{
    private readonly IKeyValueStore<TKey, TValue> _inner;

    internal ReadOnlyKeyValueStoreWrapper(IKeyValueStore<TKey, TValue> inner)
    {
        _inner = inner;
    }

    /// <summary>The value of the key, or the default if the store has none.</summary>
    public TValue? Get(TKey key) => _inner.Get(key);

    /// <summary>All entries of the store.</summary>
    public IEnumerable<KeyValue<TKey, TValue>> All() => _inner.All();

    /// <summary>The entries from one key to the other, both included.</summary>
    public IEnumerable<KeyValue<TKey, TValue>> Range(TKey from, TKey to) => _inner.Range(from, to);

    /// <summary>About how many entries the store holds.</summary>
    public long ApproximateNumEntries => _inner.ApproximateNumEntries;
}
