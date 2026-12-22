namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// A part of Control's state as this instance knows it. It is read without waiting for a change that is being stored:
/// every request asks for the roles.
/// </summary>
internal sealed class StateHolder<T>
    where T : class
{
    private readonly Lock _updating = new();
    private readonly Lock _taking = new();
    private readonly IStateStore<T> _store;
    private readonly Func<T, T> _clone;
    private readonly Action<T>? _complete;
    private volatile T _current;

    /// <param name="store">Where the state is kept.</param>
    /// <param name="clone">Copies a state.</param>
    /// <param name="complete">Adds what a state always has and a store need not.</param>
    public StateHolder(IStateStore<T> store, Func<T, T> clone, Action<T>? complete = null)
    {
        _store = store;
        _clone = clone;
        _complete = complete;
        _current = Completed(store.Load());
        store.Changed += () =>
        {
            Take();
            Changed?.Invoke();
        };
        // What came between the first look and the subscription.
        Take();
    }

    /// <summary>Raised after every change, also one of another instance.</summary>
    public event Action? Changed;

    /// <summary>The state. It is not to be changed.</summary>
    public T Current => _current;

    public bool IsShared => _store.IsShared;

    /// <summary>
    /// Changes the state. <paramref name="change"/> gets a copy and says whether it changed anything.
    /// </summary>
    /// <returns>Whether anything was to be changed, and whether that is stored.</returns>
    public (bool Changed, bool Stored) Update(Func<T, bool> change)
    {
        bool stored;
        lock (_updating)
        {
            var before = _current;
            var after = _clone(before);
            if (!change(after))
                return (false, true);

            stored = _store.Save(before, after);
            if (_store.IsShared)
                Take();
            else
                _current = after;
        }
        Changed?.Invoke();
        return (true, stored);
    }

    // One at a time, so that an older state does not replace a newer one.
    private void Take()
    {
        lock (_taking)
            _current = Completed(_store.Load());
    }

    private T Completed(T state)
    {
        _complete?.Invoke(state);
        return state;
    }
}
