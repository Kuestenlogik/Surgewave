namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Context for resolving pipeline variables during configuration.
/// </summary>
public sealed record PipelineVariableContext
{
    /// <summary>The id of the pipeline the variables are resolved for.</summary>
    public required string PipelineId { get; init; }

    /// <summary>The name of the pipeline the variables are resolved for.</summary>
    public required string PipelineName { get; init; }

    /// <summary>
    /// The id of the node the variables are resolved for, or <c>null</c> for the pipeline as a whole.
    /// </summary>
    public string? NodeId { get; init; }

    /// <summary>The parameters of the pipeline, by name.</summary>
    public IReadOnlyDictionary<string, string> Parameters { get; init; } = new Dictionary<string, string>();
}
