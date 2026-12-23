namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Lambda-based processor supplier.
/// </summary>
public sealed class LambdaProcessorSupplier<TKeyIn, TValueIn, TKeyOut, TValueOut>
    : IProcessorSupplier<TKeyIn, TValueIn, TKeyOut, TValueOut>
{
    private readonly Func<IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut>> _supplier;

    /// <summary>Creates a supplier from a function.</summary>
    public LambdaProcessorSupplier(Func<IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut>> supplier)
    {
        _supplier = supplier;
    }

    /// <inheritdoc/>
    public IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut> Get() => _supplier();
}
