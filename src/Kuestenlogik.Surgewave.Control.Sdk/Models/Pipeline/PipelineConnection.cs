namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>A connection between two nodes.</summary>
public record PipelineConnection
{
    /// <summary>Id it is known by.</summary>
    public required string Id { get; init; }

    /// <summary>Node the records come from.</summary>
    public required string SourceNodeId { get; init; }

    /// <summary>Node the records go to.</summary>
    public required string TargetNodeId { get; init; }

    /// <summary>Topic the records pass through; null until the pipeline has one.</summary>
    public string? InternalTopic { get; init; }

    /// <summary>
    /// Connection type: "normal" (default) or "error" for error-routing connections.
    /// </summary>
    public string? Type { get; init; }
}
