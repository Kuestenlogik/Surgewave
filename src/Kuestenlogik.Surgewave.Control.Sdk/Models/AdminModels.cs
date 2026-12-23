namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Overview info for a single cluster in multi-cluster view.
/// </summary>
public sealed class ClusterOverviewInfo
{
    /// <summary>Id of the cluster.</summary>
    public string ClusterId { get; set; } = "";

    /// <summary>Name to show for the cluster.</summary>
    public string DisplayName { get; set; } = "";

    /// <summary>Health of the cluster in one word.</summary>
    public string Status { get; set; } = "Unknown";

    /// <summary>How many brokers there are.</summary>
    public int BrokerCount { get; set; }

    /// <summary>How many topics there are.</summary>
    public int TopicCount { get; set; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; set; }

    /// <summary>How many consumer groups there are.</summary>
    public int ConsumerGroupCount { get; set; }

    /// <summary>Broker that is the controller.</summary>
    public int ControllerId { get; set; }

    /// <summary>State of the Raft node the answer came from; null when the broker did not say.</summary>
    public string? RaftState { get; set; }

    /// <summary>Records per second over all brokers.</summary>
    public double ThroughputMessagesPerSec { get; set; }

    /// <summary>Bytes per second over all brokers.</summary>
    public double ThroughputBytesPerSec { get; set; }

    /// <summary>When the cluster was asked last.</summary>
    public DateTimeOffset LastChecked { get; set; }
}

/// <summary>
/// Broker configuration entry with source and default tracking.
/// </summary>
public sealed class BrokerConfigEntry
{
    /// <summary>Name of the setting.</summary>
    public string Key { get; set; } = "";

    /// <summary>Value the broker runs with.</summary>
    public string Value { get; set; } = "";

    /// <summary>Value it has when nothing sets it.</summary>
    public string? DefaultValue { get; set; }

    /// <summary>Where the value comes from.</summary>
    public ConfigSource Source { get; set; } = ConfigSource.Default;

    /// <summary>Whether it can only be set in the configuration file.</summary>
    public bool IsReadOnly { get; set; }

    /// <summary>Whether the value is hidden, as a password is.</summary>
    public bool IsSensitive { get; set; }

    /// <summary>What the setting does.</summary>
    public string? Documentation { get; set; }

    /// <summary>Group the setting is listed in.</summary>
    public string Category { get; set; } = "General";

    /// <summary>Whether something set it to another value than its default.</summary>
    public bool IsModified => Source != ConfigSource.Default && Value != DefaultValue;
}

/// <summary>Where the value of a setting comes from.</summary>
public enum ConfigSource
{
    /// <summary>Nothing sets it.</summary>
    Default,

    /// <summary>The broker's configuration file.</summary>
    StaticBroker,

    /// <summary>Set at runtime for one broker.</summary>
    DynamicBroker,

    /// <summary>Set at runtime for the whole cluster.</summary>
    DynamicCluster,

    /// <summary>Set at runtime for a topic.</summary>
    DynamicTopic
}

/// <summary>
/// Role definition for UI-level role management.
/// </summary>
public sealed class RoleDefinition
{
    /// <summary>Name of the role.</summary>
    public string Name { get; set; } = "";

    /// <summary>What the role is for.</summary>
    public string? Description { get; set; }

    /// <summary>What members of the role may do.</summary>
    public List<string> Permissions { get; set; } = [];

    /// <summary>Users who have the role.</summary>
    public List<string> Members { get; set; } = [];

    /// <summary>Whether the role comes with Control and cannot be deleted.</summary>
    public bool IsBuiltIn { get; set; }

    /// <summary>When it was created.</summary>
    public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UtcNow;
}

/// <summary>
/// Effective permission result for a user.
/// </summary>
public sealed class EffectivePermission
{
    /// <summary>Name of the resource.</summary>
    public string Resource { get; set; } = "";

    /// <summary>Kind of resource.</summary>
    public string ResourceType { get; set; } = "";

    /// <summary>What the user may do with it.</summary>
    public List<string> AllowedOperations { get; set; } = [];

    /// <summary>What the user may not do with it.</summary>
    public List<string> DeniedOperations { get; set; } = [];

    /// <summary>Role or rule that says so.</summary>
    public string GrantedBy { get; set; } = "";
}

/// <summary>
/// Role management state persisted in LocalStorage.
/// </summary>
public sealed class RoleManagementState
{
    /// <summary>The roles.</summary>
    public List<RoleDefinition> Roles { get; set; } = [];

    /// <summary>The roles of each user.</summary>
    public Dictionary<string, List<string>> UserRoles { get; set; } = new(StringComparer.OrdinalIgnoreCase);
}
