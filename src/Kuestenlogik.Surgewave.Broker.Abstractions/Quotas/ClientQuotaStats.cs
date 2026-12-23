namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Quota statistics for a client.
/// </summary>
public sealed record ClientQuotaStats
{
    /// <summary>The bytes the client has produced.</summary>
    public long TotalProducedBytes { get; init; }

    /// <summary>The bytes the client has fetched.</summary>
    public long TotalFetchedBytes { get; init; }

    /// <summary>How often the client was held back when producing.</summary>
    public int ProduceThrottleCount { get; init; }

    /// <summary>How often the client was held back when fetching.</summary>
    public int FetchThrottleCount { get; init; }

    /// <summary>The bytes the client can produce now without being held back.</summary>
    public long AvailableProduceTokens { get; init; }

    /// <summary>The bytes the client can fetch now without being held back.</summary>
    public long AvailableFetchTokens { get; init; }

    /// <summary>When the client last produced or fetched.</summary>
    public DateTime LastActivity { get; init; }
}
