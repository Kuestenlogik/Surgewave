namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>How a part of Control's state is divided into documents: what can be changed on its own is one of its own.</summary>
public interface IStateDocuments<T>
    where T : class
{
    /// <summary>What the keys begin with.</summary>
    IReadOnlyList<string> Prefixes { get; }

    IReadOnlyDictionary<string, string> Divide(T state);

    T Assemble(IReadOnlyDictionary<string, string> documents);
}
