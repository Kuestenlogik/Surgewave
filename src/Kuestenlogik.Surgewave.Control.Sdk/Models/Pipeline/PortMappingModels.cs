namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Frontend mirror of SubPipelinePortMapping for sub-pipeline port mapping.
/// </summary>
public sealed record SubPipelinePortMappingModel
{
    /// <summary>Pipeline the node stands for; null for a connector.</summary>
    public required string SubPipelineId { get; init; }

    /// <summary>Where records come in.</summary>
    public List<PortMappingModel> InputMappings { get; init; } = [];

    /// <summary>Where records go out.</summary>
    public List<PortMappingModel> OutputMappings { get; init; } = [];
}

/// <summary>
/// Maps a parent port to a sub-pipeline node.
/// </summary>
public sealed record PortMappingModel
{
    /// <summary>Port of the node that stands for the pipeline.</summary>
    public required string ParentPortId { get; init; }

    /// <summary>Node inside the pipeline the port leads to.</summary>
    public required string SubPipelineNodeId { get; init; }

    /// <summary>Name shown on that node.</summary>
    public string? SubNodeLabel { get; init; }
}
