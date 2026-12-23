namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// State of a cluster link.
/// </summary>
public enum ClusterLinkState
{
    /// <summary>Connecting to the other cluster for the first time.</summary>
    Initializing,

    /// <summary>Mirroring.</summary>
    Active,

    /// <summary>Stopped on request, and can go on.</summary>
    Paused,

    /// <summary>Not mirroring because of an error. The link keeps trying.</summary>
    Error
}

/// <summary>
/// Status information for a cluster link.
/// </summary>
public sealed record ClusterLinkStatus
{
    /// <summary>The id of the link.</summary>
    public required string LinkId { get; init; }

    /// <summary>What the link is doing.</summary>
    public required ClusterLinkState State { get; init; }

    /// <summary>The id of the other cluster, or <c>null</c> as long as it is not known.</summary>
    public string? RemoteClusterId { get; init; }

    /// <summary>The number of topics the link mirrors.</summary>
    public int MirroredTopicCount { get; init; }

    /// <summary>The messages all mirrors together lag behind.</summary>
    public long TotalLagMessages { get; init; }

    /// <summary>When the link last fetched, or <c>null</c> if it never has.</summary>
    public DateTimeOffset? LastFetchTimestamp { get; init; }

    /// <summary>What went wrong last, or <c>null</c> if nothing did.</summary>
    public string? ErrorMessage { get; init; }
}
