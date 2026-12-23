namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Value transformer interface.
/// </summary>
public interface IValueTransformer<TValueIn, TValueOut>
{
    /// <summary>Called once before the first record.</summary>
    void Init(ProcessorContext context);

    /// <summary>Turns a value into another.</summary>
    TValueOut Transform(TValueIn value);

    /// <summary>Called once after the last record.</summary>
    void Close();
}
