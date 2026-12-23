using Blazor.Diagrams.Core.Geometry;
using Blazor.Diagrams.Core.Models;
using Kuestenlogik.Surgewave.Control.Models.Pipeline;

namespace Kuestenlogik.Surgewave.Control.Components.Pipeline;

/// <summary>
/// Diagram node representing a pipeline in the cross-pipeline lineage view.
/// </summary>
public sealed class PipelineLineageNode : NodeModel
{
    /// <summary>Creates a node at a position on the canvas.</summary>
    public PipelineLineageNode(Point position) : base(position) { }

    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Name of the pipeline.</summary>
    public required string Name { get; set; }

    /// <summary>State the pipeline is in.</summary>
    public PipelineStatus Status { get; set; }

    /// <summary>How many nodes the pipeline has.</summary>
    public int NodeCount { get; set; }

    /// <summary>Topics the pipeline reads.</summary>
    public List<string> SourceTopics { get; set; } = [];

    /// <summary>Topics the pipeline writes.</summary>
    public List<string> SinkTopics { get; set; } = [];
}
