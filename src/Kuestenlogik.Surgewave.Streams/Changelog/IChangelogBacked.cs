namespace Kuestenlogik.Surgewave.Streams.Changelog;

/// <summary>
/// Marker interface for state stores that are backed by a changelog topic.
/// Provides metadata needed for changelog restoration without requiring
/// knowledge of the generic type parameters at runtime.
/// </summary>
public interface IChangelogBacked
{
    /// <summary>
    /// The changelog topic name for this store.
    /// </summary>
    string ChangelogTopicName { get; }

    /// <summary>
    /// How the changelog topic is created, if it is not there yet.
    /// </summary>
    ChangelogConfig ChangelogConfig => ChangelogConfig.Default;

    /// <summary>
    /// The partition of the changelog that the next change goes to: the one of the record that is being processed.
    /// </summary>
    int ChangelogPartition { get; }

    /// <summary>
    /// Restores a single record from the changelog.
    /// Tombstones (empty value) trigger a delete.
    /// </summary>
    void RestoreRecord(byte[] key, byte[] value);
}
