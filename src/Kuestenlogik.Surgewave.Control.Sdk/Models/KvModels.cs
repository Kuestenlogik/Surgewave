namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Summary information about a KV bucket (mirror of the broker's KvBucketInfo).
/// </summary>
public sealed record KvBucketModel(
    string Name,
    int KeyCount,
    long TotalValueBytes,
    long LatestRevision,
    KvBucketConfigModel? Config);

/// <summary>
/// Configuration of a KV bucket (mirror of the broker's KvBucketConfig).
/// </summary>
public sealed record KvBucketConfigModel
{
    /// <summary>How many earlier values of a key are kept.</summary>
    public int MaxHistoryPerKey { get; init; } = 1;

    /// <summary>How long a value is kept; null for ever.</summary>
    public TimeSpan? Ttl { get; init; }

    /// <summary>How large a value may be, in bytes.</summary>
    public int MaxValueSize { get; init; } = 1024 * 1024;

    /// <summary>How large the bucket may become, in bytes; null for no limit.</summary>
    public long? MaxBucketSize { get; init; }

    /// <summary>How many copies the bucket has.</summary>
    public int Replicas { get; init; } = 1;

    /// <summary>What the bucket is for.</summary>
    public string? Description { get; init; }
}

/// <summary>
/// Request body for creating a KV bucket (mirror of the broker's CreateBucketRequest).
/// </summary>
public sealed record CreateKvBucketRequest
{
    /// <summary>Name of the bucket.</summary>
    public string Name { get; init; } = "";

    /// <summary>How many earlier values of a key are kept; null for the default.</summary>
    public int? MaxHistoryPerKey { get; init; }

    /// <summary>How long a value is kept, in seconds; null for ever.</summary>
    public double? TtlSeconds { get; init; }

    /// <summary>How large a value may be, in bytes; null for the default.</summary>
    public int? MaxValueSize { get; init; }

    /// <summary>How large the bucket may become, in bytes; null for no limit.</summary>
    public long? MaxBucketSize { get; init; }

    /// <summary>How many copies the bucket has; null for the default.</summary>
    public int? Replicas { get; init; }

    /// <summary>What the bucket is for.</summary>
    public string? Description { get; init; }
}

/// <summary>
/// A KV entry revision; the value is base64-encoded for JSON transport.
/// </summary>
public sealed record KvEntryModel(
    string Key,
    string ValueBase64,
    long Revision,
    DateTimeOffset Created,
    string Operation);
