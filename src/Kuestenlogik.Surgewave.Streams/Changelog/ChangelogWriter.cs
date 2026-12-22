namespace Kuestenlogik.Surgewave.Streams.Changelog;

/// <summary>
/// Writes state store changes to a changelog topic for durability and recovery. A change goes to the partition of the
/// record it comes from: whoever gets that partition of the input next restores the store from there.
/// </summary>
internal sealed class ChangelogWriter<TKey, TValue>
    where TKey : notnull
{
    private readonly ISerde<TKey> _keySerde;
    private readonly ISerde<TValue> _valueSerde;
    private readonly ProcessorContext _context;

    public string TopicName { get; }

    public ChangelogWriter(
        string? applicationId, string storeName, ISerde<TKey> keySerde, ISerde<TValue> valueSerde, ProcessorContext context)
    {
        TopicName = TopicNameFor(applicationId ?? context.ApplicationId, storeName);
        _keySerde = keySerde;
        _valueSerde = valueSerde;
        _context = context;
    }

    public static string TopicNameFor(string? applicationId, string storeName) => $"{applicationId}-{storeName}-changelog";

    /// <summary>
    /// Writes a put operation to the changelog.
    /// </summary>
    public void Write(TKey key, TValue value)
        => _context.Producer?.SendChange(TopicName, _context.Partition, _keySerde.Serialize(key), _valueSerde.Serialize(value));

    /// <summary>
    /// Writes a delete (tombstone) operation to the changelog.
    /// </summary>
    public void Delete(TKey key)
        => _context.Producer?.SendChange(TopicName, _context.Partition, _keySerde.Serialize(key), []);
}
