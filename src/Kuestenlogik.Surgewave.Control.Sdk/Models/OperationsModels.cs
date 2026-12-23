namespace Kuestenlogik.Surgewave.Control.Models;

// --- Consumer Lag Models ---

/// <summary>
/// Consumer lag information for a single consumer group.
/// </summary>
public sealed record ConsumerGroupLag(
    string GroupId,
    string State,
    long TotalLag,
    IReadOnlyList<TopicPartitionLag> Partitions);

/// <summary>
/// Per-partition lag information within a consumer group.
/// </summary>
public sealed record TopicPartitionLag(
    string Topic,
    int Partition,
    long CurrentOffset,
    long EndOffset,
    long Lag,
    string? ConsumerId);

// --- Alerting Models ---

/// <summary>
/// An alert rule that triggers notifications when conditions are met.
/// </summary>
public sealed class AlertRule
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; set; } = Guid.NewGuid().ToString("N")[..8];

    /// <summary>Name of the rule.</summary>
    public string Name { get; set; } = "";

    /// <summary>What the rule watches.</summary>
    public AlertRuleType Type { get; set; } = AlertRuleType.ConsumerLag;

    /// <summary>How bad it is when the rule fires.</summary>
    public AlertSeverity Severity { get; set; } = AlertSeverity.Warning;

    /// <summary>Whether it is on.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Consumer group or other thing it watches; null for all.</summary>
    public string? Target { get; set; }

    /// <summary>Value at which it fires.</summary>
    public double Threshold { get; set; }

    /// <summary>How the value is compared.</summary>
    public string? Condition { get; set; }

    /// <summary>Minutes until it may fire again.</summary>
    public int CooldownMinutes { get; set; } = 5;

    /// <summary>Ids of the channels that are told.</summary>
    public List<string> NotificationChannels { get; set; } = [];

    /// <summary>When it was created.</summary>
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Types of alert rules.
/// </summary>
public enum AlertRuleType
{
    /// <summary>A consumer group is behind.</summary>
    ConsumerLag,

    /// <summary>Too many requests fail.</summary>
    ErrorRate,

    /// <summary>The broker does not answer.</summary>
    BrokerDown,

    /// <summary>The log takes up too much space.</summary>
    DiskUsage,

    /// <summary>Requests take too long.</summary>
    HighLatency,

    /// <summary>Partitions have fewer copies than they should.</summary>
    UnderReplicatedPartitions,

    /// <summary>Too little is written.</summary>
    LowThroughput
}

/// <summary>
/// Alert severity levels.
/// </summary>
public enum AlertSeverity
{
    /// <summary>Good to know.</summary>
    Info,

    /// <summary>Should be looked at.</summary>
    Warning,

    /// <summary>Needs somebody now.</summary>
    Critical
}

/// <summary>
/// A triggered alert instance.
/// </summary>
public sealed class AlertEvent
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; set; } = Guid.NewGuid().ToString("N")[..8];

    /// <summary>Rule that fired.</summary>
    public string RuleId { get; set; } = "";

    /// <summary>Name of the rule that fired.</summary>
    public string RuleName { get; set; } = "";

    /// <summary>What the rule watches.</summary>
    public AlertRuleType Type { get; set; }

    /// <summary>How bad it is.</summary>
    public AlertSeverity Severity { get; set; }

    /// <summary>What is wrong, in words.</summary>
    public string Message { get; set; } = "";

    /// <summary>Value when it fired.</summary>
    public double CurrentValue { get; set; }

    /// <summary>Value at which the rule fires.</summary>
    public double Threshold { get; set; }

    /// <summary>When it fired.</summary>
    public DateTime FiredAt { get; set; } = DateTime.UtcNow;

    /// <summary>When somebody took note; null while nobody has.</summary>
    public DateTime? AcknowledgedAt { get; set; }

    /// <summary>Who took note; null while nobody has.</summary>
    public string? AcknowledgedBy { get; set; }

    /// <summary>Whether it is over.</summary>
    public bool IsResolved { get; set; }

    /// <summary>When it was over; null while it is not.</summary>
    public DateTime? ResolvedAt { get; set; }
}

/// <summary>
/// Notification channel configuration.
/// </summary>
public sealed class NotificationChannel
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; set; } = Guid.NewGuid().ToString("N")[..8];

    /// <summary>Name of the channel.</summary>
    public string Name { get; set; } = "";

    /// <summary>How the channel is reached.</summary>
    public NotificationChannelType Type { get; set; }

    /// <summary>Whether it is on.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>What the channel needs, such as an address or a token.</summary>
    public Dictionary<string, string> Config { get; set; } = [];
}

/// <summary>
/// Types of notification channels.
/// </summary>
public enum NotificationChannelType
{
    /// <summary>A Slack webhook.</summary>
    Slack,

    /// <summary>Mail.</summary>
    Email,

    /// <summary>PagerDuty.</summary>
    PagerDuty,

    /// <summary>A Microsoft Teams webhook.</summary>
    MicrosoftTeams,

    /// <summary>Any address that takes a POST.</summary>
    Webhook
}

// --- Performance Advisor Models ---

/// <summary>
/// A performance recommendation from the advisor.
/// </summary>
public sealed class PerformanceRecommendation
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; set; } = Guid.NewGuid().ToString("N")[..8];

    /// <summary>What it is about.</summary>
    public RecommendationType Type { get; set; }

    /// <summary>How much it matters.</summary>
    public RecommendationSeverity Severity { get; set; }

    /// <summary>The advice in a line.</summary>
    public string Title { get; set; } = "";

    /// <summary>What was found.</summary>
    public string Description { get; set; } = "";

    /// <summary>What to do about it.</summary>
    public string? ActionableAdvice { get; set; }

    /// <summary>Topic, group or broker it is about.</summary>
    public string? AffectedResource { get; set; }

    /// <summary>Value that was found.</summary>
    public double? CurrentValue { get; set; }

    /// <summary>Value that would be better.</summary>
    public double? RecommendedValue { get; set; }

    /// <summary>When it was found.</summary>
    public DateTime DetectedAt { get; set; } = DateTime.UtcNow;

    /// <summary>Whether somebody waved it aside.</summary>
    public bool IsDismissed { get; set; }
}

/// <summary>
/// Types of performance recommendations.
/// </summary>
public enum RecommendationType
{
    /// <summary>One partition gets much more than the others.</summary>
    HotPartition,

    /// <summary>A partition has fewer copies than it should.</summary>
    UnderReplicatedPartition,

    /// <summary>The records are spread unevenly over the partitions.</summary>
    PartitionSkew,

    /// <summary>Something keeps more from getting through.</summary>
    ThroughputBottleneck,

    /// <summary>Requests take too long.</summary>
    HighLatency,

    /// <summary>A consumer group is behind.</summary>
    ConsumerLag,

    /// <summary>Some members of a group have much more to do than others.</summary>
    UnbalancedConsumerGroup,

    /// <summary>A consumer group no longer reads.</summary>
    InactiveConsumerGroup,

    /// <summary>A topic has more partitions than it needs.</summary>
    TopicOverProvisioned,

    /// <summary>A topic has too few partitions.</summary>
    TopicUnderProvisioned
}

/// <summary>
/// Severity of a recommendation.
/// </summary>
public enum RecommendationSeverity
{
    /// <summary>Good to know.</summary>
    Info,

    /// <summary>Should be looked at.</summary>
    Warning,

    /// <summary>Should be done soon.</summary>
    Critical
}
