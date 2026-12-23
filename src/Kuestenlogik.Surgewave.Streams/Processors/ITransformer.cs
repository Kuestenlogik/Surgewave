namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Transformer interface for stateful transformations.
/// </summary>
public interface ITransformer<TKeyIn, TValueIn, TKeyOut, TValueOut>
{
    /// <summary>Called once before the first record.</summary>
    void Init(ProcessorContext context);

    /// <summary>Turns a record into any number of others.</summary>
    IEnumerable<KeyValue<TKeyOut, TValueOut>> Transform(TKeyIn key, TValueIn value);

    /// <summary>Called once after the last record.</summary>
    void Close();
}
