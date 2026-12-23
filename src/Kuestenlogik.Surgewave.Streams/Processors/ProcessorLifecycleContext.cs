namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Context provided to processor lifecycle hooks.
/// </summary>
public sealed record ProcessorLifecycleContext
{
    /// <summary>Name of the node.</summary>
    public required string NodeName { get; init; }

    /// <summary>Context the node runs in.</summary>
    public required ProcessorContext ProcessorContext { get; init; }

    /// <summary>Set when the application is to stop.</summary>
    public CancellationToken ShutdownToken { get; init; }

    /// <summary>How long the node may take to end.</summary>
    public TimeSpan ShutdownTimeout { get; init; }
}
