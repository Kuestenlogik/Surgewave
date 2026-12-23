namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>A pipeline.</summary>
public record PipelineDefinition
{
    /// <summary>Id it is known by.</summary>
    public required string Id { get; init; }

    /// <summary>Name of the pipeline.</summary>
    public required string Name { get; init; }

    /// <summary>What it is for.</summary>
    public string? Description { get; init; }

    /// <summary>Its nodes.</summary>
    public required List<PipelineNode> Nodes { get; init; }

    /// <summary>Its connections.</summary>
    public required List<PipelineConnection> Connections { get; init; }

    /// <summary>State it is in.</summary>
    public PipelineStatus Status { get; init; }

    /// <summary>When it was created.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>When it was changed last.</summary>
    public DateTimeOffset? UpdatedAt { get; init; }
    /// <summary>
    /// Server-side parameters are a flat key→value map (serialized as a JSON object).
    /// The richer editor-side <see cref="PipelineParameter"/> list is client-only.
    /// </summary>
    public Dictionary<string, string>? Parameters { get; init; }

    /// <summary>Environments it can run in, each with its own values.</summary>
    public List<PipelineEnvironment> Environments { get; init; } = [];

    /// <summary>When it starts by itself; null for never.</summary>
    public ScheduleConfig? Schedule { get; init; }
}
