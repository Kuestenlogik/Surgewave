namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Processor supplier interface.
/// </summary>
public interface IProcessorSupplier<TKeyIn, TValueIn, TKeyOut, TValueOut>
{
    /// <summary>Creates a processor.</summary>
    IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut> Get();
}
