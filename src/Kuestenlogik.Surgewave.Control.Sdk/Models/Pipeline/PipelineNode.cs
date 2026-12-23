namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>A node of a pipeline.</summary>
public record PipelineNode
{
    /// <summary>Id it is known by.</summary>
    public required string Id { get; init; }

    /// <summary>Kind of connector, such as its class name.</summary>
    public required string ConnectorType { get; init; }

    /// <summary>Configuration of the connector.</summary>
    public required Dictionary<string, string> Config { get; init; }

    /// <summary>Distance from the left edge of the canvas.</summary>
    public required double X { get; init; }

    /// <summary>Distance from the top edge of the canvas.</summary>
    public required double Y { get; init; }

    /// <summary>Name shown on the node.</summary>
    public string? Label { get; init; }

    /// <summary>Where the node runs; null lets the cluster choose.</summary>
    public NodePlacementConfig? Placement { get; init; }

    /// <summary>Pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineId { get; init; }

    /// <summary>How its ports match those of the pipeline it stands for, as JSON.</summary>
    public string? PortMappingsJson { get; init; }

    /// <summary>What happens to records that fail; null for the default.</summary>
    public RetryPolicy? RetryPolicy { get; init; }

    /// <summary>Whether it stands for a pipeline.</summary>
    public bool IsComposite => !string.IsNullOrEmpty(SubPipelineId);
}

/// <summary>
/// Placement configuration for a pipeline node (Control UI model).
/// </summary>
public sealed record NodePlacementConfig
{
    /// <summary>Placement strategy: Auto, TagBased, Manual.</summary>
    public string Strategy { get; init; } = "Auto";

    /// <summary>Required worker tags (for TagBased strategy).</summary>
    public string[] RequiredTags { get; init; } = [];

    /// <summary>Explicit WorkerId (for Manual strategy).</summary>
    public string? WorkerId { get; init; }

    /// <summary>Allow auto-install of missing plugins.</summary>
    public bool AllowAutoInstall { get; init; } = true;
}
