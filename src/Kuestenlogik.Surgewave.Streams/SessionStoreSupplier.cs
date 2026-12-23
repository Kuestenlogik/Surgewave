namespace Kuestenlogik.Surgewave.Streams;

/// <summary>
/// Session store supplier.
/// </summary>
public sealed class SessionStoreSupplier<TKey, TValue> : IStoreSupplier<ISessionStore<TKey, TValue>>
    where TKey : notnull
{
    /// <inheritdoc/>
    public string Name { get; }
    private readonly TimeSpan _retentionPeriod;

    /// <summary>Creates the session store supplier.</summary>
    public SessionStoreSupplier(string name, TimeSpan retentionPeriod)
    {
        Name = name;
        _retentionPeriod = retentionPeriod;
    }

    /// <inheritdoc/>
    public ISessionStore<TKey, TValue> Get() => new InMemorySessionStore<TKey, TValue>(Name, _retentionPeriod);
}
