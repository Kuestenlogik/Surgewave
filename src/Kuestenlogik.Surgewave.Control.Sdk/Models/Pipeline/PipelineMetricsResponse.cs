namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Response model for pipeline metrics from the broker API.
/// </summary>
public record PipelineMetricsResponse
{
    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Records that went through.</summary>
    public long TotalRecords { get; init; }

    /// <summary>Records that failed.</summary>
    public long TotalErrors { get; init; }

    /// <summary>Records per second.</summary>
    public double RecordsPerSec { get; init; }

    /// <summary>The numbers of each node.</summary>
    public Dictionary<string, NodeMetricsInfo> Nodes { get; init; } = new();

    /// <summary>The numbers of each connection.</summary>
    public Dictionary<string, ConnectionMetricsInfo> Connections { get; init; } = new();
}

/// <summary>
/// Metrics for a single node.
/// </summary>
public record NodeMetricsInfo
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>Records that came in.</summary>
    public long RecordsIn { get; init; }

    /// <summary>Records that went out.</summary>
    public long RecordsOut { get; init; }

    /// <summary>Records it failed on.</summary>
    public long Errors { get; init; }

    /// <summary>Mean time a record took, in milliseconds.</summary>
    public double AvgLatencyMs { get; init; }

    /// <summary>Time within which 99 of 100 records were done, in milliseconds.</summary>
    public double P99LatencyMs { get; init; }

    /// <summary>Records per second.</summary>
    public double RecordsPerSec { get; init; }
}

/// <summary>
/// Metrics for a single connection between nodes.
/// </summary>
public record ConnectionMetricsInfo
{
    /// <summary>Id of the connection.</summary>
    public required string ConnectionId { get; init; }

    /// <summary>Topic the records pass through.</summary>
    public string? Topic { get; init; }

    /// <summary>How many records wait in it.</summary>
    public long QueueDepth { get; init; }

    /// <summary>Records per second.</summary>
    public double ThroughputPerSec { get; init; }

    /// <summary>How far the reading node is behind.</summary>
    public BackPressureLevel Level { get; init; }
}

/// <summary>
/// Back-pressure severity level.
/// </summary>
public enum BackPressureLevel
{
    /// <summary>It keeps up.</summary>
    Normal,

    /// <summary>It is falling behind.</summary>
    Warning,

    /// <summary>It is far behind.</summary>
    Critical
}
