namespace Kuestenlogik.Surgewave.Streams.Monitoring;

/// <summary>
/// Provides consumer lag information for a streams application.
/// </summary>
public interface IStreamsLagProvider
{
    /// <summary>How far the application is behind.</summary>
    ApplicationLag GetApplicationLag();

    /// <summary>How far the application is behind in a partition; null when it does not read it.</summary>
    StreamsPartitionLag? GetPartitionLag(string topic, int partition);

    /// <summary>Records the application has not read, over all partitions.</summary>
    long GetTotalLag();
}
