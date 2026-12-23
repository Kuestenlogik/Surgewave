namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// Where a part of Control's state is kept: in a file of this instance, or shared with the other instances of Control (#67).
/// </summary>
public interface IStateStore<T>
    where T : class
{
    /// <summary>
    /// Whether what is stored is the truth and not what this instance holds: a change that was not stored has not
    /// happened then.
    /// </summary>
    bool IsShared { get; }

    /// <summary>Raised when what is stored has changed, also through another instance.</summary>
    event Action? Changed;

    /// <summary>The state as it is now.</summary>
    T Load();

    /// <summary>Stores what <paramref name="after"/> has changed about <paramref name="before"/>; whether that worked.</summary>
    bool Save(T before, T after);
}
