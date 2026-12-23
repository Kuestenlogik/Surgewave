namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// Client for fetching real-time metrics from Surgewave broker.
/// </summary>
public interface IMetricsClient
{
    /// <summary>
    /// Fetches current metrics from the broker's Prometheus endpoint.
    /// </summary>
    Task<MetricsSnapshot> GetMetricsAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// Per-topic metrics.
/// </summary>
public sealed record TopicMetrics
{
    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; } = "";

    /// <summary>Records written since the broker started.</summary>
    public double MessagesProducedTotal { get; init; }

    /// <summary>Records read since the broker started.</summary>
    public double MessagesFetchedTotal { get; init; }

    /// <summary>Bytes written since the broker started.</summary>
    public double BytesProducedTotal { get; init; }

    /// <summary>Bytes read since the broker started.</summary>
    public double BytesFetchedTotal { get; init; }
}

/// <summary>
/// Snapshot of broker metrics at a point in time.
/// </summary>
public sealed record MetricsSnapshot
{
    /// <summary>When the numbers were read.</summary>
    public DateTime Timestamp { get; init; } = DateTime.UtcNow;

    // Throughput
    /// <summary>Records written since the broker started.</summary>
    public double MessagesProducedTotal { get; init; }

    /// <summary>Records read since the broker started.</summary>
    public double MessagesFetchedTotal { get; init; }

    /// <summary>Bytes written since the broker started.</summary>
    public double BytesProducedTotal { get; init; }

    /// <summary>Bytes read since the broker started.</summary>
    public double BytesFetchedTotal { get; init; }

    // Latency (from histograms)
    /// <summary>Time within which half the writes were done.</summary>
    public double ProduceLatencyP50 { get; init; }

    /// <summary>Time within which 90 of 100 writes were done.</summary>
    public double ProduceLatencyP90 { get; init; }

    /// <summary>Time within which 99 of 100 writes were done.</summary>
    public double ProduceLatencyP99 { get; init; }

    /// <summary>Time within which half the reads were done.</summary>
    public double FetchLatencyP50 { get; init; }

    /// <summary>Time within which 90 of 100 reads were done.</summary>
    public double FetchLatencyP90 { get; init; }

    /// <summary>Time within which 99 of 100 reads were done.</summary>
    public double FetchLatencyP99 { get; init; }

    // Connections
    /// <summary>Connections that are open.</summary>
    public int ActiveConnections { get; init; }

    /// <summary>Connections since the broker started.</summary>
    public long ConnectionsTotal { get; init; }

    // Topics & Partitions
    /// <summary>How many topics there are.</summary>
    public int TopicCount { get; init; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; init; }

    /// <summary>Size of all logs, in bytes.</summary>
    public long TotalLogSizeBytes { get; init; }

    // Consumer Groups
    /// <summary>Consumer groups with members.</summary>
    public int ActiveConsumerGroups { get; init; }

    /// <summary>Records the slowest consumer group is behind.</summary>
    public long MaxConsumerLag { get; init; }

    // Transactions
    /// <summary>Transactions that are open.</summary>
    public int ActiveTransactions { get; init; }

    /// <summary>Transactions since the broker started.</summary>
    public long TransactionsTotal { get; init; }

    /// <summary>Transactions that were committed.</summary>
    public long TransactionCommitsTotal { get; init; }

    /// <summary>Transactions that were aborted.</summary>
    public long TransactionAbortsTotal { get; init; }

    // Errors
    /// <summary>Requests that failed.</summary>
    public long ErrorsTotal { get; init; }

    /// <summary>Writes that failed.</summary>
    public long ProduceErrorsTotal { get; init; }

    /// <summary>Requests that were slowed down by a quota.</summary>
    public long ThrottledRequestsTotal { get; init; }

    // Requests
    /// <summary>Requests since the broker started.</summary>
    public long RequestsTotal { get; init; }

    // Per-topic metrics
    /// <summary>The numbers of each topic.</summary>
    public IReadOnlyList<TopicMetrics> TopicMetrics { get; init; } = [];
}
