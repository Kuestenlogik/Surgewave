namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Value transformer with key access.
/// </summary>
public interface IValueTransformerWithKey<TKey, TValueIn, TValueOut>
{
    /// <summary>Called once before the first record.</summary>
    void Init(ProcessorContext context);

    /// <summary>Turns a value into another; the key is only for reading.</summary>
    TValueOut Transform(TKey key, TValueIn value);

    /// <summary>Called once after the last record.</summary>
    void Close();
}
