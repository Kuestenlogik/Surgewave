namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// A versioned snapshot of a pipeline definition.
/// </summary>
public record PipelineVersionEntry
{
    /// <summary>The number of the version.</summary>
    public required int Version { get; init; }

    /// <summary>The pipeline as it was in this version.</summary>
    public required PipelineDefinition Definition { get; init; }

    /// <summary>When the version was saved.</summary>
    public required DateTimeOffset CreatedAt { get; init; }

    /// <summary>What was changed, in the words of its author.</summary>
    public string? ChangeDescription { get; init; }
}
