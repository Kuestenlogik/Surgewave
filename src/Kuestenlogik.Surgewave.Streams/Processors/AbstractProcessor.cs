namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Base processor implementation.
/// </summary>
public abstract class AbstractProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut> : IProcessor<TKeyIn, TValueIn, TKeyOut, TValueOut>
{
    /// <summary>Context the processor runs in.</summary>
    protected ProcessorContext Context { get; private set; } = null!;

    /// <inheritdoc/>
    public virtual void Init(ProcessorContext context)
    {
        Context = context;
    }

    /// <inheritdoc/>
    public abstract void Process(StreamRecord<TKeyIn, TValueIn> record);

    /// <inheritdoc/>
    public virtual void Close() { }

    /// <summary>Passes a record on to the next processors.</summary>
    protected void Forward(TKeyOut key, TValueOut value, ISerde<TKeyOut> keySerde, ISerde<TValueOut> valueSerde)
    {
        Context.Forward(key, value, keySerde, valueSerde);
    }
}
