namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Export format for pipelines with metadata for portability.
/// </summary>
public record PipelineExportFormat
{
    /// <summary>Version of the form.</summary>
    public string Version { get; init; } = "1.0";

    /// <summary>When it was exported.</summary>
    public DateTimeOffset ExportedAt { get; init; }

    /// <summary>Version of Surgewave it was exported from.</summary>
    public string? SurgewaveVersion { get; init; }

    /// <summary>The pipeline.</summary>
    public PipelineExportData Pipeline { get; init; } = null!;
}

/// <summary>
/// Pipeline data within an export.
/// </summary>
public record PipelineExportData
{
    /// <summary>Name of the pipeline.</summary>
    public string Name { get; init; } = "";

    /// <summary>What it is for.</summary>
    public string? Description { get; init; }

    /// <summary>Its nodes.</summary>
    public List<PipelineNodeExport> Nodes { get; init; } = [];

    /// <summary>Its connections.</summary>
    public List<PipelineConnectionExport> Connections { get; init; } = [];

    /// <summary>Pipelines its nodes stand for, by their id.</summary>
    public Dictionary<string, PipelineExportData>? SubPipelines { get; init; }

    /// <summary>Values to set for its parameters.</summary>
    public Dictionary<string, string>? Parameters { get; init; }

    /// <summary>When it starts by itself; null for never.</summary>
    public ScheduleConfig? Schedule { get; init; }
}

/// <summary>
/// Node data for export.
/// </summary>
public record PipelineNodeExport
{
    /// <summary>Id of the node.</summary>
    public string NodeId { get; init; } = "";

    /// <summary>Kind of connector, such as its class name.</summary>
    public string ConnectorType { get; init; } = "";

    /// <summary>Configuration of the connector.</summary>
    public Dictionary<string, string> Config { get; init; } = new();

    /// <summary>Distance from the left edge of the canvas.</summary>
    public double X { get; init; }

    /// <summary>Distance from the top edge of the canvas.</summary>
    public double Y { get; init; }

    /// <summary>Name shown on the node.</summary>
    public string? Label { get; init; }

    /// <summary>Pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineId { get; init; }

    /// <summary>What happens to records that fail; null for the default.</summary>
    public RetryPolicy? RetryPolicy { get; init; }
}

/// <summary>
/// Connection data for export.
/// </summary>
public record PipelineConnectionExport
{
    /// <summary>Node the records come from.</summary>
    public string SourceNodeId { get; init; } = "";

    /// <summary>Node the records go to.</summary>
    public string TargetNodeId { get; init; } = "";

    /// <summary>Connection type as the server's numeric enum (0 = normal, 1 = error).</summary>
    public int? Type { get; init; }
}

/// <summary>
/// Request to import a pipeline.
/// </summary>
public record ImportPipelineRequest
{
    /// <summary>The exported pipeline.</summary>
    public PipelineExportFormat Export { get; init; } = null!;

    /// <summary>Name to give it; null keeps its own.</summary>
    public string? NameOverride { get; init; }
}

/// <summary>
/// Summary of a pipeline template.
/// </summary>
public record PipelineTemplateSummary
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; init; } = "";

    /// <summary>Name of the pipeline.</summary>
    public string Name { get; init; } = "";

    /// <summary>What it is for.</summary>
    public string Description { get; init; } = "";

    /// <summary>Group it is listed in.</summary>
    public string Category { get; init; } = "";

    /// <summary>Icon to show for it.</summary>
    public string? Icon { get; init; }
}

/// <summary>
/// Pipeline template with full data.
/// </summary>
public record PipelineTemplate
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; init; } = "";

    /// <summary>Name of the pipeline.</summary>
    public string Name { get; init; } = "";

    /// <summary>What it is for.</summary>
    public string Description { get; init; } = "";

    /// <summary>Group it is listed in.</summary>
    public string Category { get; init; } = "";

    /// <summary>Icon to show for it.</summary>
    public string? Icon { get; init; }

    /// <summary>The pipeline it makes.</summary>
    public PipelineExportData Pipeline { get; init; } = null!;
}
