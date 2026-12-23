namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Represents a version of a pipeline definition.
/// </summary>
public record PipelineVersion
{
    /// <summary>
    /// Unique identifier for this version.
    /// </summary>
    public required string Id { get; init; }

    /// <summary>
    /// The pipeline this version belongs to.
    /// </summary>
    public required string PipelineId { get; init; }

    /// <summary>
    /// Sequential version number.
    /// </summary>
    public int VersionNumber { get; init; }

    /// <summary>
    /// The complete pipeline definition at this version.
    /// </summary>
    public required PipelineDefinition Definition { get; init; }

    /// <summary>
    /// Brief summary of changes in this version.
    /// </summary>
    public string? ChangeSummary { get; init; }

    /// <summary>
    /// User who created this version.
    /// </summary>
    public string? ChangedBy { get; init; }

    /// <summary>
    /// When this version was created.
    /// </summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>
    /// Whether this is the current active version.
    /// </summary>
    public bool IsCurrent { get; init; }
}

/// <summary>
/// Summary of a pipeline version for listing.
/// </summary>
public record PipelineVersionSummary
{
    /// <summary>Id of the version.</summary>
    public required string Id { get; init; }

    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Number of the version, counted from 1.</summary>
    public int VersionNumber { get; init; }

    /// <summary>What was changed.</summary>
    public string? ChangeSummary { get; init; }

    /// <summary>Who changed it.</summary>
    public string? ChangedBy { get; init; }

    /// <summary>When it was created.</summary>
    public DateTimeOffset CreatedAt { get; init; }

    /// <summary>Whether the pipeline is at this version.</summary>
    public bool IsCurrent { get; init; }

    /// <summary>How many nodes it has.</summary>
    public int NodeCount { get; init; }

    /// <summary>How many connections it has.</summary>
    public int ConnectionCount { get; init; }
}

/// <summary>
/// Response containing version list.
/// </summary>
public record PipelineVersionListResponse
{
    /// <summary>The versions, newest first.</summary>
    public List<PipelineVersionSummary> Versions { get; init; } = [];

    /// <summary>How many versions there are.</summary>
    public int TotalCount { get; init; }
}

/// <summary>
/// Diff between two pipeline versions.
/// </summary>
public record PipelineVersionDiff
{
    /// <summary>Id of the version that is compared.</summary>
    public required string FromVersionId { get; init; }

    /// <summary>Id of the version it is compared with.</summary>
    public required string ToVersionId { get; init; }

    /// <summary>Number of the version that is compared.</summary>
    public int FromVersionNumber { get; init; }

    /// <summary>Number of the version it is compared with.</summary>
    public int ToVersionNumber { get; init; }

    /// <summary>The nodes that differ.</summary>
    public List<NodeDiff> NodeChanges { get; init; } = [];

    /// <summary>The connections that differ.</summary>
    public List<ConnectionDiff> ConnectionChanges { get; init; } = [];
}

/// <summary>
/// Change to a node between versions.
/// </summary>
public record NodeDiff
{
    /// <summary>Id of the node.</summary>
    public required string NodeId { get; init; }

    /// <summary>What happened to it.</summary>
    public required DiffType Type { get; init; }

    /// <summary>The node before; null when it is new.</summary>
    public PipelineNode? OldNode { get; init; }

    /// <summary>The node after; null when it is gone.</summary>
    public PipelineNode? NewNode { get; init; }

    /// <summary>What is different about it.</summary>
    public List<string> ChangedProperties { get; init; } = [];
}

/// <summary>
/// Change to a connection between versions.
/// </summary>
public record ConnectionDiff
{
    /// <summary>Id of the connection.</summary>
    public required string ConnectionId { get; init; }

    /// <summary>What happened to it.</summary>
    public required DiffType Type { get; init; }

    /// <summary>The connection before; null when it is new.</summary>
    public PipelineConnection? OldConnection { get; init; }

    /// <summary>The connection after; null when it is gone.</summary>
    public PipelineConnection? NewConnection { get; init; }
}

/// <summary>
/// Type of change in a diff.
/// </summary>
public enum DiffType
{
    /// <summary>It is new.</summary>
    Added,

    /// <summary>It is gone.</summary>
    Removed,

    /// <summary>It is different.</summary>
    Modified
}
