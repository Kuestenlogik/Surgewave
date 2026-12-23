namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Base processor interface.
/// </summary>
public interface IProcessor
{
    /// <summary>Called once before the first record.</summary>
    void Init(ProcessorContext context);

    /// <summary>Called for every record.</summary>
    void Process(byte[] key, byte[] value, long timestamp);

    /// <summary>Called once after the last record.</summary>
    void Close();
}

/// <summary>
/// Typed processor interface.
/// </summary>
public interface IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut>
{
    /// <summary>Called once before the first record.</summary>
    void Init(ProcessorContext context);

    /// <summary>Called for every record.</summary>
    void Process(StreamRecord<TKeyIn, TValueIn> record);

    /// <summary>Called once after the last record.</summary>
    void Close();
}
