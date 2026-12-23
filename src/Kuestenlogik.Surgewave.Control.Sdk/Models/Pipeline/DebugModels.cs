namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Debug state for a pipeline, including paused nodes and active breakpoints.
/// </summary>
public record DebugState
{
    /// <summary>Nodes that wait, by their id.</summary>
    public Dictionary<string, PausedNodeInfo> PausedNodes { get; init; } = new();

    /// <summary>Ids of the nodes that stop at the next record.</summary>
    public HashSet<string> Breakpoints { get; init; } = [];
}

/// <summary>
/// Information about a node paused at a breakpoint.
/// </summary>
public record PausedNodeInfo
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>Key of the record the node waits with.</summary>
    public string? RecordKey { get; init; }

    /// <summary>Value of the record the node waits with.</summary>
    public string? RecordValue { get; init; }

    /// <summary>When it stopped.</summary>
    public DateTimeOffset PausedAt { get; init; }

    /// <summary>How many records wait behind it.</summary>
    public int QueueDepth { get; init; }
}
