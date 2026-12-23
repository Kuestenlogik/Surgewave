namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// A configurable parameter for a pipeline.
/// Supports variable substitution via ${param.name} syntax in node configs.
/// </summary>
public record PipelineParameter
{
    /// <summary>Name of the parameter.</summary>
    public required string Name { get; init; }

    /// <summary>Value it has when none is given.</summary>
    public string DefaultValue { get; init; } = "";

    /// <summary>What it is for.</summary>
    public string? Description { get; init; }

    /// <summary>Whether the value is hidden.</summary>
    public bool IsSecret { get; init; }

    /// <summary>Kind of value it takes.</summary>
    public string Type { get; init; } = "string";
}

/// <summary>
/// A named environment with parameter value overrides.
/// </summary>
public record PipelineEnvironment
{
    /// <summary>Name of the environment.</summary>
    public required string Name { get; init; }

    /// <summary>Values that differ there.</summary>
    public Dictionary<string, string> Overrides { get; init; } = new();
}
