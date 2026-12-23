namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Aggregated metrics for a pipeline.
/// </summary>
public record PipelineMetrics
{
    /// <summary>The id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>When the pipeline was started.</summary>
    public DateTimeOffset StartedAt { get; init; }

    /// <summary>The records the pipeline has processed since then.</summary>
    public long TotalRecordsProcessed { get; init; }

    /// <summary>The errors of all nodes since then.</summary>
    public long TotalErrors { get; init; }

    /// <summary>The records processed per second.</summary>
    public double RecordsPerSecond { get; init; }

    /// <summary>The metrics of each node, by node id.</summary>
    public required Dictionary<string, NodeMetrics> Nodes { get; init; }

    /// <summary>The metrics of each connection, by connection id.</summary>
    public Dictionary<string, ConnectionMetrics> Connections { get; init; } = new();
}

/// <summary>
/// Metrics for a single node within a pipeline.
/// </summary>
public record NodeMetrics
{
    /// <summary>The id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>The records the node has taken in.</summary>
    public long RecordsIn { get; init; }

    /// <summary>The records the node has passed on.</summary>
    public long RecordsOut { get; init; }

    /// <summary>The records the node has failed on.</summary>
    public long Errors { get; init; }

    /// <summary>The average time the node takes for a record, in milliseconds.</summary>
    public double AvgLatencyMs { get; init; }

    /// <summary>The time that half of the records stay below, in milliseconds.</summary>
    public double P50LatencyMs { get; init; }

    /// <summary>The time that 95 percent of the records stay below, in milliseconds.</summary>
    public double P95LatencyMs { get; init; }

    /// <summary>The time that 99 percent of the records stay below, in milliseconds.</summary>
    public double P99LatencyMs { get; init; }

    /// <summary>How often a record was tried again.</summary>
    public long RetryAttempts { get; init; }

    /// <summary>The records that failed even at the last attempt.</summary>
    public long RetryExhausted { get; init; }
}

/// <summary>
/// Metrics for a connection between pipeline nodes.
/// </summary>
public record ConnectionMetrics
{
    /// <summary>The id of the connection.</summary>
    public required string ConnectionId { get; init; }

    /// <summary>The topic behind the connection, or <c>null</c> if it has none.</summary>
    public string? Topic { get; init; }

    /// <summary>The records waiting on the connection.</summary>
    public long QueueDepth { get; init; }

    /// <summary>The records that pass the connection per second.</summary>
    public double ThroughputPerSec { get; init; }
}
