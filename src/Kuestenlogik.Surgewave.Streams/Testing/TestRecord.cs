namespace Kuestenlogik.Surgewave.Streams.Testing;

/// <summary>
/// A test record with key, value, and optional timestamp/headers.
/// Used by TestInputTopic and TestOutputTopic.
/// </summary>
public sealed class TestRecord<TKey, TValue>
{
    /// <summary>Key of the record.</summary>
    public TKey Key { get; }

    /// <summary>Value of the record.</summary>
    public TValue Value { get; }

    /// <summary>Timestamp of the record in Unix milliseconds.</summary>
    public long Timestamp { get; }

    /// <summary>Headers of the record; null for none.</summary>
    public IReadOnlyDictionary<string, byte[]>? Headers { get; }

    /// <summary>Creates a record.</summary>
    public TestRecord(TKey key, TValue value, long timestamp = 0, IReadOnlyDictionary<string, byte[]>? headers = null)
    {
        Key = key;
        Value = value;
        Timestamp = timestamp;
        Headers = headers;
    }

    /// <inheritdoc/>
    public override string ToString() => $"TestRecord({Key}, {Value}, ts={Timestamp})";
}
