namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>A part of Control's state in the documents that all instances share (#67).</summary>
public sealed class SharedStateStore<T> : IStateStore<T>
    where T : class
{
    private readonly ISharedDocuments _shared;
    private readonly IStateDocuments<T> _documents;

    /// <summary>Creates a store over documents that several instances of Control share.</summary>
    public SharedStateStore(ISharedDocuments shared, IStateDocuments<T> documents)
    {
        _shared = shared;
        _documents = documents;
        shared.Changed += keys =>
        {
            if (keys.Any(key => documents.Prefixes.Any(prefix => key.StartsWith(prefix, StringComparison.Ordinal))))
                Changed?.Invoke();
        };
    }

    /// <inheritdoc/>
    public event Action? Changed;

    /// <inheritdoc/>
    public bool IsShared => true;

    /// <inheritdoc/>
    public T Load() => _documents.Assemble(
        _documents.Prefixes.SelectMany(_shared.Get).ToDictionary(StringComparer.Ordinal));

    /// <inheritdoc/>
    public bool Save(T before, T after)
    {
        var was = _documents.Divide(before);
        var becomes = _documents.Divide(after);
        var changes = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var (key, json) in becomes)
        {
            if (was.GetValueOrDefault(key) != json)
                changes[key] = json;
        }
        foreach (var key in was.Keys.Where(key => !becomes.ContainsKey(key)))
            changes[key] = null;

        return changes.Count == 0 || _shared.Write(changes);
    }
}
