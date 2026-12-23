namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Input data for a specific node in a dry run.
/// </summary>
public record DryRunInput
{
    /// <summary>The node the records are given to.</summary>
    public required string NodeId { get; init; }

    /// <summary>The records.</summary>
    public required List<DryRunRecord> Records { get; init; }
}

/// <summary>
/// A simplified record for dry-run input/output.
/// </summary>
public record DryRunRecord
{
    /// <summary>The key, or <c>null</c> for none.</summary>
    public string? Key { get; init; }

    /// <summary>The value, or <c>null</c> for none.</summary>
    public string? Value { get; init; }

    /// <summary>The headers, or <c>null</c> for none.</summary>
    public Dictionary<string, string>? Headers { get; init; }
}

/// <summary>
/// Result of a pipeline dry run.
/// </summary>
public record DryRunResult
{
    /// <summary>Whether the run got through without an error.</summary>
    public bool Success { get; init; }

    /// <summary>What each node took in and gave out, by node id.</summary>
    public required Dictionary<string, DryRunNodeTrace> NodeTraces { get; init; }

    /// <summary>Why the run failed, or <c>null</c> if it did not.</summary>
    public string? Error { get; init; }
}

/// <summary>
/// Trace of a single node's execution during a dry run.
/// </summary>
public record DryRunNodeTrace
{
    /// <summary>The id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>The type name of the node.</summary>
    public required string ConnectorType { get; init; }

    /// <summary>The number of records the node took in.</summary>
    public int InputCount { get; init; }

    /// <summary>The number of records the node gave out.</summary>
    public int OutputCount { get; init; }

    /// <summary>The records the node gave out.</summary>
    public required List<DryRunRecord> Outputs { get; init; }

    /// <summary>What went wrong in the node.</summary>
    public required List<string> Errors { get; init; }
}

/// <summary>
/// Request body for dry-run endpoint.
/// </summary>
public record DryRunRequest
{
    /// <summary>The records to run with, by node.</summary>
    public List<DryRunInput>? Inputs { get; init; }
}
