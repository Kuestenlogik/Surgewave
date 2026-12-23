namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Represents a pipeline execution.
/// </summary>
public record ExecutionRecord
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; init; } = "";

    /// <summary>Id of the pipeline.</summary>
    public string PipelineId { get; init; } = "";

    /// <summary>Name of the pipeline.</summary>
    public string PipelineName { get; init; } = "";

    /// <summary>State it is in.</summary>
    public ExecutionStatus Status { get; init; }

    /// <summary>When it began.</summary>
    public DateTimeOffset StartedAt { get; init; }

    /// <summary>When it ended; null while it runs.</summary>
    public DateTimeOffset? CompletedAt { get; init; }

    /// <summary>How long it took, in milliseconds.</summary>
    public long? DurationMs { get; init; }

    /// <summary>How many records went through.</summary>
    public long RecordsProcessed { get; init; }

    /// <summary>Records it failed on.</summary>
    public long RecordsFailed { get; init; }

    /// <summary>Why it failed; null when it did not.</summary>
    public string? Error { get; init; }

    /// <summary>Stack trace of the error; null when there was none.</summary>
    public string? StackTrace { get; init; }

    /// <summary>What each node did.</summary>
    public List<NodeExecutionRecord> Nodes { get; init; } = [];

    /// <summary>What started it, such as <c>manual</c>.</summary>
    public string TriggerType { get; init; } = "manual";

    /// <summary>More about what started it.</summary>
    public Dictionary<string, string>? TriggerMetadata { get; init; }
}

/// <summary>
/// Node-level execution record.
/// </summary>
public record NodeExecutionRecord
{
    /// <summary>Id of the node.</summary>
    public string NodeId { get; init; } = "";

    /// <summary>Name shown on the node.</summary>
    public string? NodeLabel { get; init; }

    /// <summary>Kind of connector, such as its class name.</summary>
    public string ConnectorType { get; init; } = "";

    /// <summary>State it is in.</summary>
    public ExecutionStatus Status { get; init; }

    /// <summary>Records that came in.</summary>
    public long RecordsIn { get; init; }

    /// <summary>Records that went out.</summary>
    public long RecordsOut { get; init; }

    /// <summary>Records it failed on.</summary>
    public long RecordsFailed { get; init; }

    /// <summary>How long it took, in milliseconds.</summary>
    public long DurationMs { get; init; }

    /// <summary>Why it failed; null when it did not.</summary>
    public string? Error { get; init; }

    /// <summary>Some of the records that came in.</summary>
    public List<SampleRecord>? SampleInputs { get; init; }

    /// <summary>Some of the records that went out.</summary>
    public List<SampleRecord>? SampleOutputs { get; init; }
}

/// <summary>
/// Sample record for debugging.
/// </summary>
public record SampleRecord
{
    /// <summary>Key of the record; null for none.</summary>
    public string? Key { get; init; }

    /// <summary>Value of the record; null for none.</summary>
    public string? Value { get; init; }

    /// <summary>Timestamp of the record.</summary>
    public DateTimeOffset Timestamp { get; init; }

    /// <summary>Whether the value was cut short.</summary>
    public bool Truncated { get; init; }

    /// <summary>Headers of the record.</summary>
    public Dictionary<string, string>? Headers { get; init; }
}

/// <summary>
/// Execution status.
/// </summary>
public enum ExecutionStatus
{
    /// <summary>It has not begun.</summary>
    Pending,

    /// <summary>It is running.</summary>
    Running,

    /// <summary>It ended by itself.</summary>
    Completed,

    /// <summary>It ended with an error.</summary>
    Failed,

    /// <summary>Somebody stopped it.</summary>
    Cancelled
}

/// <summary>
/// Response containing a list of executions.
/// </summary>
public record ExecutionListResponse
{
    /// <summary>The runs, newest first.</summary>
    public List<ExecutionRecord> Executions { get; init; } = [];

    /// <summary>How many runs there are.</summary>
    public int TotalCount { get; init; }

    /// <summary>Whether there are more than were returned.</summary>
    public bool HasMore { get; init; }
}

/// <summary>
/// Real-time execution stats.
/// </summary>
public record ExecutionStats
{
    /// <summary>Id of the run.</summary>
    public string ExecutionId { get; init; } = "";

    /// <summary>Id of the pipeline.</summary>
    public string PipelineId { get; init; } = "";

    /// <summary>When it began.</summary>
    public DateTimeOffset StartedAt { get; init; }

    /// <summary>Records that came into its nodes.</summary>
    public long TotalRecordsIn { get; init; }

    /// <summary>Records that left its nodes.</summary>
    public long TotalRecordsOut { get; init; }

    /// <summary>Records its nodes failed on.</summary>
    public long TotalRecordsFailed { get; init; }

    /// <summary>The numbers of each node.</summary>
    public List<NodeStats> NodeStats { get; init; } = [];
}

/// <summary>
/// Real-time node stats.
/// </summary>
public record NodeStats
{
    /// <summary>Id of the node.</summary>
    public string NodeId { get; init; } = "";

    /// <summary>Records that came in.</summary>
    public long RecordsIn { get; init; }

    /// <summary>Records that went out.</summary>
    public long RecordsOut { get; init; }

    /// <summary>Records it failed on.</summary>
    public long RecordsFailed { get; init; }
}
