namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>How a part of Control's state is divided into documents: what can be changed on its own is one of its own.</summary>
public interface IStateDocuments<T>
    where T : class
{
    /// <summary>What the keys begin with.</summary>
    IReadOnlyList<string> Prefixes { get; }

    /// <summary>Divides the state into documents by their key.</summary>
    IReadOnlyDictionary<string, string> Divide(T state);

    /// <summary>Puts the state together from its documents.</summary>
    T Assemble(IReadOnlyDictionary<string, string> documents);
}
