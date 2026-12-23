namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Describes how parent pipeline ports map to sub-pipeline source/sink nodes.
/// </summary>
public sealed record SubPipelinePortMapping
{
    /// <summary>The id of the pipeline that is embedded.</summary>
    public required string SubPipelineId { get; init; }

    /// <summary>How the inputs of the parent node reach the embedded pipeline.</summary>
    public List<PortMapping> InputMappings { get; init; } = [];

    /// <summary>How the outputs of the embedded pipeline reach the parent node.</summary>
    public List<PortMapping> OutputMappings { get; init; } = [];
}

/// <summary>
/// Maps a parent-level port to a specific node within a sub-pipeline.
/// </summary>
public sealed record PortMapping
{
    /// <summary>The id of the port on the parent node.</summary>
    public required string ParentPortId { get; init; }

    /// <summary>The id of the node in the embedded pipeline.</summary>
    public required string SubPipelineNodeId { get; init; }

    /// <summary>The label of that node, for display.</summary>
    public string? SubNodeLabel { get; init; }
}
