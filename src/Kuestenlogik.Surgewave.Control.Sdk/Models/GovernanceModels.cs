namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Result of comparing two schema versions.
/// </summary>
public sealed class SchemaDiffResult
{
    /// <summary>The version that is compared.</summary>
    public int OldVersion { get; set; }

    /// <summary>The version it is compared with.</summary>
    public int NewVersion { get; set; }

    /// <summary>What is different.</summary>
    public List<SchemaDiffEntry> Entries { get; set; } = [];

    /// <summary>Whether something changed that breaks readers or writers.</summary>
    public bool HasBreakingChanges => Entries.Any(e => e.IsBreaking);

    /// <summary>How many parts were added.</summary>
    public int AddedCount => Entries.Count(e => e.ChangeType == DiffChangeType.Added);

    /// <summary>How many parts were removed.</summary>
    public int RemovedCount => Entries.Count(e => e.ChangeType == DiffChangeType.Removed);

    /// <summary>How many parts were changed.</summary>
    public int ModifiedCount => Entries.Count(e => e.ChangeType == DiffChangeType.Modified);
}

/// <summary>
/// A single difference entry between two schema versions.
/// </summary>
public sealed class SchemaDiffEntry
{
    /// <summary>Where in the schema.</summary>
    public string Path { get; set; } = "";

    /// <summary>What happened there.</summary>
    public DiffChangeType ChangeType { get; set; }

    /// <summary>What it was; null when it was not there.</summary>
    public string? OldValue { get; set; }

    /// <summary>What it is now; null when it is gone.</summary>
    public string? NewValue { get; set; }

    /// <summary>Whether it breaks readers or writers.</summary>
    public bool IsBreaking { get; set; }

    /// <summary>The change in words.</summary>
    public string? Description { get; set; }
}

/// <summary>What happened to a part of a schema.</summary>
public enum DiffChangeType
{
    /// <summary>It is new.</summary>
    Added,

    /// <summary>It is gone.</summary>
    Removed,

    /// <summary>It is different.</summary>
    Modified,

    /// <summary>It is the same.</summary>
    Unchanged
}

/// <summary>
/// Schema usage information: which topics reference a schema subject.
/// </summary>
public sealed class SchemaUsageInfo
{
    /// <summary>Subject the schema is in.</summary>
    public string Subject { get; set; } = "";

    /// <summary>Newest version.</summary>
    public int LatestVersion { get; set; }

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    public string SchemaType { get; set; } = "AVRO";

    /// <summary>How many versions it has.</summary>
    public int VersionCount { get; set; }

    /// <summary>Topics that use it.</summary>
    public List<string> Topics { get; set; } = [];

    /// <summary>How many fields it has.</summary>
    public int FieldCount { get; set; }

    /// <summary>Whether no topic uses it.</summary>
    public bool IsOrphaned => Topics.Count == 0;

    /// <summary>What a new version must stay compatible with; null follows the registry's setting.</summary>
    public string? CompatibilityLevel { get; set; }
}

/// <summary>
/// Topic catalog entry with business metadata.
/// </summary>
public sealed class CatalogEntry
{
    /// <summary>Name of the topic.</summary>
    public string TopicName { get; set; } = "";

    /// <summary>What the topic carries.</summary>
    public string? Description { get; set; }

    /// <summary>Who answers for it.</summary>
    public string? Owner { get; set; }

    /// <summary>Team that answers for it.</summary>
    public string? Team { get; set; }

    /// <summary>Words to find it by.</summary>
    public List<string> Tags { get; set; } = [];

    /// <summary>How sensitive the personal data in it is.</summary>
    public PiiClassification PiiClassification { get; set; } = PiiClassification.None;

    /// <summary>Fields with personal data.</summary>
    public List<string> PiiFields { get; set; } = [];

    /// <summary>Subject of its schema; null for none.</summary>
    public string? SchemaSubject { get; set; }

    /// <summary>When it was created.</summary>
    public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UtcNow;

    /// <summary>When it was changed last.</summary>
    public DateTimeOffset UpdatedAt { get; set; } = DateTimeOffset.UtcNow;

    /// <summary>Anything else worth knowing.</summary>
    public string? Notes { get; set; }

    /// <summary>How good the data is.</summary>
    public DataQuality Quality { get; set; } = DataQuality.Unknown;
}

/// <summary>How sensitive personal data is.</summary>
public enum PiiClassification
{
    /// <summary>There is none.</summary>
    None,

    /// <summary>Hardly sensitive.</summary>
    Low,

    /// <summary>Somewhat sensitive.</summary>
    Medium,

    /// <summary>Sensitive.</summary>
    High,

    /// <summary>Must not get out.</summary>
    Critical
}

/// <summary>How good data is.</summary>
public enum DataQuality
{
    /// <summary>Nobody has said.</summary>
    Unknown,

    /// <summary>Raw, as it came in.</summary>
    Bronze,

    /// <summary>Cleaned.</summary>
    Silver,

    /// <summary>Ready to be used.</summary>
    Gold,

    /// <summary>The best there is.</summary>
    Platinum
}

/// <summary>
/// Full catalog with all entries and tag aggregation.
/// </summary>
public sealed class DataCatalogState
{
    /// <summary>The entries by topic.</summary>
    public Dictionary<string, CatalogEntry> Entries { get; set; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Tags to choose from.</summary>
    public List<string> AvailableTags { get; set; } = ["streaming", "events", "commands", "snapshots", "dlq", "changelog", "metrics", "logs", "internal", "public-api", "private", "deprecated"];

    /// <summary>Teams to choose from.</summary>
    public List<string> AvailableTeams { get; set; } = [];
}
