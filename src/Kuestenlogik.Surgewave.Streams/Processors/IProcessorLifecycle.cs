namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Optional lifecycle interface for processor nodes.
/// Implement this on custom processors to receive init/close callbacks with context.
/// </summary>
public interface IProcessorLifecycle
{
    /// <summary>Called when the node begins.</summary>
    void OnInit(ProcessorLifecycleContext context);

    /// <summary>Called when the node ends.</summary>
    void OnClose(ProcessorLifecycleContext context);
}
