namespace Kuestenlogik.Surgewave.Pipelines;

/// <summary>
/// Thrown when a pipeline definition under construction is invalid — an unnamed pipeline is
/// exported, a connection references an unknown node, the graph contains a cycle, or a
/// fluent stage is used in a way the target node cannot express.
/// </summary>
public sealed class PipelineBuildException : Exception
{
    /// <summary>Creates a new <see cref="PipelineBuildException"/> with the given message.</summary>
    public PipelineBuildException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Creates a new <see cref="PipelineBuildException"/> with the given message and its cause.
    /// </summary>
    public PipelineBuildException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
