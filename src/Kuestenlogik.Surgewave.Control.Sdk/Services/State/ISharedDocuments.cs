namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// JSON documents by key that every instance of Control sees (#67). Two instances that change different documents at the
/// same time both succeed; of two changes to the same one, the later stays.
/// </summary>
public interface ISharedDocuments
{
    /// <summary>
    /// What the keys of documents begin with whose deletion need not be proven: anybody who can write to where the
    /// documents are can delete these. In return nothing of them remains.
    /// </summary>
    const string Forgettable = "history/";

    /// <summary>Raised with the keys that have changed, by this instance or another.</summary>
    event Action<IReadOnlyCollection<string>>? Changed;

    /// <summary>The documents whose key begins with <paramref name="prefix"/>, by key.</summary>
    IReadOnlyDictionary<string, string> Get(string prefix);

    /// <summary>
    /// Writes the documents, a null deletes, and waits until this instance sees them. False if they could not be written.
    /// </summary>
    bool Write(IReadOnlyDictionary<string, string?> documents);
}
