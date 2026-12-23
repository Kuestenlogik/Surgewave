namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Result of analyzing proposed pipeline changes for hot-deploy compatibility.
/// </summary>
public sealed record HotDeployAnalysis
{
    /// <summary>Whether the pipeline has to be stopped for the changes.</summary>
    public bool RequiresRestart { get; init; }

    /// <summary>Why it has to be stopped.</summary>
    public List<string> RestartReasons { get; init; } = [];

    /// <summary>Nodes whose configuration changes.</summary>
    public List<NodeConfigChange> ConfigChangedNodes { get; init; } = [];

    /// <summary>Whether the changes can be made while it runs.</summary>
    public bool IsHotDeployable => !RequiresRestart && ConfigChangedNodes.Count > 0;
}

/// <summary>A node whose configuration changes.</summary>
public sealed record NodeConfigChange
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>The settings that change.</summary>
    public Dictionary<string, ConfigChange> ChangedKeys { get; init; } = new();
}

/// <summary>A setting before and after.</summary>
public sealed record ConfigChange(string? OldValue, string? NewValue);

/// <summary>
/// Request to update a pipeline (used for hot-deploy analysis).
/// </summary>
public sealed record UpdatePipelineRequest
{
    /// <summary>New name; null keeps the old one.</summary>
    public string? Name { get; init; }

    /// <summary>New description; null keeps the old one.</summary>
    public string? Description { get; init; }

    /// <summary>New nodes; null keeps the old ones.</summary>
    public List<PipelineNode>? Nodes { get; init; }

    /// <summary>New connections; null keeps the old ones.</summary>
    public List<PipelineConnection>? Connections { get; init; }
}

/// <summary>
/// Port information for sub-pipeline mapping.
/// </summary>
public sealed record SubPipelinePortInfo
{
    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Where records come into the pipeline.</summary>
    public List<PortInfo> InputPorts { get; init; } = [];

    /// <summary>Where records leave the pipeline.</summary>
    public List<PortInfo> OutputPorts { get; init; } = [];
}

/// <summary>A node that brings records into a pipeline or takes them out.</summary>
public sealed record PortInfo
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>Name shown on the node.</summary>
    public string? Label { get; init; }

    /// <summary>Kind of connector, such as its class name.</summary>
    public required string ConnectorType { get; init; }
}
