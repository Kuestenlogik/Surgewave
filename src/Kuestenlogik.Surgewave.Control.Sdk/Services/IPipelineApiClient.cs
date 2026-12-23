using Kuestenlogik.Surgewave.Control.Models.Pipeline;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Works with the broker's pipelines.</summary>
public interface IPipelineApiClient
{
    /// <summary>The pipelines.</summary>
    Task<IReadOnlyList<PipelineDefinition>> ListPipelinesAsync(CancellationToken cancellationToken = default);

    /// <summary>A pipeline; null when there is none with this id.</summary>
    Task<PipelineDefinition?> GetPipelineAsync(string id, CancellationToken cancellationToken = default);

    /// <summary>Creates a pipeline.</summary>
    Task<PipelineDefinition> CreatePipelineAsync(string name, string? description, List<PipelineNode> nodes, List<PipelineConnection> connections, CancellationToken cancellationToken = default);

    /// <summary>Replaces the content of a pipeline.</summary>
    Task<PipelineDefinition> UpdatePipelineAsync(string id, string name, string? description, List<PipelineNode> nodes, List<PipelineConnection> connections, CancellationToken cancellationToken = default);

    /// <summary>Deletes a pipeline.</summary>
    Task DeletePipelineAsync(string id, CancellationToken cancellationToken = default);

    /// <summary>Starts a pipeline.</summary>
    Task StartPipelineAsync(string id, CancellationToken cancellationToken = default);

    /// <summary>Stops a pipeline.</summary>
    Task StopPipelineAsync(string id, CancellationToken cancellationToken = default);

    /// <summary>How the nodes of a pipeline are doing; null when it does not exist.</summary>
    Task<PipelineRuntimeStatus?> GetPipelineStatusAsync(string id, CancellationToken cancellationToken = default);

    // Import/Export
    /// <summary>A pipeline in the form it can be imported from.</summary>
    Task<PipelineExportFormat> ExportPipelineAsync(string id, CancellationToken cancellationToken = default);

    /// <summary>Creates a pipeline from an exported one.</summary>
    Task<PipelineDefinition> ImportPipelineAsync(PipelineExportFormat export, string? nameOverride = null, CancellationToken cancellationToken = default);

    // Templates
    /// <summary>The templates to choose from.</summary>
    Task<IReadOnlyList<PipelineTemplateSummary>> ListTemplatesAsync(CancellationToken cancellationToken = default);

    /// <summary>A template; null when there is none with this id.</summary>
    Task<PipelineTemplate?> GetTemplateAsync(string templateId, CancellationToken cancellationToken = default);

    /// <summary>Creates a pipeline from a template.</summary>
    Task<PipelineDefinition> CreateFromTemplateAsync(string templateId, string? name = null, CancellationToken cancellationToken = default);

    // Execution history
    /// <summary>The runs of a pipeline, newest first.</summary>
    Task<ExecutionListResponse> ListExecutionsAsync(string pipelineId, int limit = 50, int offset = 0, CancellationToken cancellationToken = default);

    /// <summary>A run; null when there is none with this id.</summary>
    Task<ExecutionRecord?> GetExecutionAsync(string pipelineId, string executionId, CancellationToken cancellationToken = default);

    // Metrics
    /// <summary>The numbers of a running pipeline; null when there are none.</summary>
    Task<PipelineMetricsResponse?> GetPipelineMetricsAsync(string pipelineId, CancellationToken cancellationToken = default);

    // Start with parameters
    /// <summary>Starts a pipeline with values for its parameters.</summary>
    Task StartPipelineWithParametersAsync(string id, Dictionary<string, string>? parameters = null, CancellationToken cancellationToken = default);

    // Debug
    /// <summary>Makes nodes stop at the next record.</summary>
    Task SetBreakpointsAsync(string pipelineId, string[] nodeIds, CancellationToken cancellationToken = default);

    /// <summary>Lets a node run through again.</summary>
    Task RemoveBreakpointAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default);

    /// <summary>Which nodes wait, and with what.</summary>
    Task<DebugState?> GetDebugStateAsync(string pipelineId, CancellationToken cancellationToken = default);

    /// <summary>Lets a waiting node handle one record.</summary>
    Task StepNodeAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default);

    /// <summary>Lets a waiting node go on.</summary>
    Task ResumeNodeAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default);

    /// <summary>Lets all waiting nodes go on.</summary>
    Task ResumeAllAsync(string pipelineId, CancellationToken cancellationToken = default);

    // Schedule
    /// <summary>When the pipeline starts by itself; null for never.</summary>
    Task<ScheduleConfig?> GetScheduleAsync(string pipelineId, CancellationToken cancellationToken = default);

    /// <summary>Changes when the pipeline starts by itself.</summary>
    Task<ScheduleConfig> UpdateScheduleAsync(string pipelineId, ScheduleConfig schedule, CancellationToken cancellationToken = default);

    // Hot-deploy
    /// <summary>Whether changes can be made while the pipeline runs.</summary>
    Task<HotDeployAnalysis?> AnalyzeChangesAsync(string pipelineId, UpdatePipelineRequest proposed, CancellationToken cancellationToken = default);

    /// <summary>Makes changes while the pipeline runs; false when they need a restart.</summary>
    Task<bool> HotDeployAsync(string pipelineId, UpdatePipelineRequest proposed, CancellationToken cancellationToken = default);

    // Provenance
    /// <summary>Makes records carry which nodes they went through.</summary>
    Task EnableProvenanceAsync(string pipelineId, CancellationToken cancellationToken = default);

    /// <summary>Stops records from carrying which nodes they went through.</summary>
    Task DisableProvenanceAsync(string pipelineId, CancellationToken cancellationToken = default);

    // Sub-pipeline ports
    /// <summary>Where records come into a pipeline and leave it.</summary>
    Task<SubPipelinePortInfo?> GetPipelinePortsAsync(string pipelineId, CancellationToken cancellationToken = default);

    // Versioning
    /// <summary>The versions of a pipeline, newest first.</summary>
    Task<PipelineVersionListResponse> ListVersionsAsync(string pipelineId, int limit = 50, int offset = 0, CancellationToken cancellationToken = default);

    /// <summary>A version of a pipeline; null when there is none with this id.</summary>
    Task<PipelineVersion?> GetVersionAsync(string pipelineId, string versionId, CancellationToken cancellationToken = default);

    /// <summary>What is different between two versions.</summary>
    Task<PipelineVersionDiff> CompareVersionsAsync(string pipelineId, string fromVersionId, string toVersionId, CancellationToken cancellationToken = default);

    /// <summary>Takes a pipeline back to an earlier version.</summary>
    Task<PipelineDefinition> RestoreVersionAsync(string pipelineId, string versionId, CancellationToken cancellationToken = default);

    /// <summary>Whether a pipeline can run, and what stands in the way.</summary>
    Task<PipelineValidationResultDto?> ValidatePipelineAsync(string id, CancellationToken ct = default);
}

/// <summary>How a pipeline is doing.</summary>
public record PipelineRuntimeStatus
{
    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>State it is in.</summary>
    public PipelineStatus Status { get; init; }

    /// <summary>How its nodes are doing.</summary>
    public required List<NodeStatus> Nodes { get; init; }
}

/// <summary>Whether a pipeline can run, and what stands in the way.</summary>
public record PipelineValidationResultDto
{
    /// <summary>Whether it can run.</summary>
    public bool IsValid { get; init; }

    /// <summary>What was found.</summary>
    public List<PipelineValidationIssueDto> Issues { get; init; } = [];
}

/// <summary>Something that was found about a pipeline.</summary>
public record PipelineValidationIssueDto
{
    /// <summary>Id of the node.</summary>
    public string NodeId { get; init; } = "";

    /// <summary>Name shown on the node.</summary>
    public string NodeLabel { get; init; } = "";

    /// <summary>How much it matters, such as <c>Error</c>.</summary>
    public string Severity { get; init; } = "Info";

    /// <summary>Which check found it.</summary>
    public string Code { get; init; } = "";

    /// <summary>What was found, in words.</summary>
    public string Message { get; init; } = "";
}

/// <summary>How a node is doing.</summary>
public record NodeStatus
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>Name of the node's connector.</summary>
    public required string ConnectorName { get; init; }

    /// <summary>State it is in.</summary>
    public required string State { get; init; }

    /// <summary>How many tasks it runs in.</summary>
    public int TaskCount { get; init; }

    /// <summary>Why it failed; null when it did not.</summary>
    public string? Error { get; init; }
}
