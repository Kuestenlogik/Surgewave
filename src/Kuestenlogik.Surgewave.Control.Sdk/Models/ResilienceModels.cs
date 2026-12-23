namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Dead letter queue topic information.
/// </summary>
public sealed class DlqTopicInfo
{
    /// <summary>Name of the dead letter topic.</summary>
    public string TopicName { get; set; } = "";

    /// <summary>Topic its records come from; null when it is not known.</summary>
    public string? SourceTopic { get; set; }

    /// <summary>How many partitions there are.</summary>
    public int PartitionCount { get; set; }

    /// <summary>How many records it has.</summary>
    public long TotalMessages { get; set; }

    /// <summary>When its oldest record was written.</summary>
    public DateTimeOffset? OldestMessage { get; set; }

    /// <summary>When its newest record was written.</summary>
    public DateTimeOffset? NewestMessage { get; set; }

    /// <summary>How many records it has for each error.</summary>
    public Dictionary<string, int> ErrorGroups { get; set; } = [];
}

/// <summary>
/// A DLQ message with error metadata.
/// </summary>
public sealed class DlqMessageInfo
{
    /// <summary>Offset of the record.</summary>
    public long Offset { get; set; }

    /// <summary>Partition of the record.</summary>
    public int Partition { get; set; }

    /// <summary>Timestamp of the record.</summary>
    public DateTimeOffset Timestamp { get; set; }

    /// <summary>Key of the record; null for none.</summary>
    public string? Key { get; set; }

    /// <summary>Value of the record; null for none.</summary>
    public string? Value { get; set; }

    /// <summary>Topic the record came from.</summary>
    public string? OriginalTopic { get; set; }

    /// <summary>Partition the record came from.</summary>
    public int? OriginalPartition { get; set; }

    /// <summary>Offset the record had there.</summary>
    public long? OriginalOffset { get; set; }

    /// <summary>Why it failed.</summary>
    public string? ErrorReason { get; set; }

    /// <summary>Type of the exception.</summary>
    public string? ErrorClass { get; set; }

    /// <summary>How often it was tried.</summary>
    public int RetryCount { get; set; }

    /// <summary>Headers of the record; null for none.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; set; } = new Dictionary<string, string>();
}

/// <summary>
/// Connector health metrics snapshot.
/// </summary>
public sealed class ConnectorHealthInfo
{
    /// <summary>Name of the connector.</summary>
    public string Name { get; set; } = "";

    /// <summary>Whether it is a source or a sink.</summary>
    public string Type { get; set; } = "";

    /// <summary>State it is in.</summary>
    public string State { get; set; } = "";

    /// <summary>How many tasks it has.</summary>
    public int TotalTasks { get; set; }

    /// <summary>How many of its tasks run.</summary>
    public int RunningTasks { get; set; }

    /// <summary>How many of its tasks failed.</summary>
    public int FailedTasks { get; set; }

    /// <summary>How many of its tasks are paused.</summary>
    public int PausedTasks { get; set; }

    /// <summary>Records per second.</summary>
    public double RecordsPerSecond { get; set; }

    /// <summary>Records that went through.</summary>
    public long TotalRecords { get; set; }

    /// <summary>Records that failed.</summary>
    public long TotalErrors { get; set; }

    /// <summary>Share of the records that failed.</summary>
    public double ErrorRate { get; set; }

    /// <summary>How long it has been running.</summary>
    public TimeSpan Uptime { get; set; }

    /// <summary>When it was restarted last.</summary>
    public DateTimeOffset LastRestartedAt { get; set; }

    /// <summary>Its tasks.</summary>
    public List<ConnectorTaskHealth> Tasks { get; set; } = [];

    /// <summary>What it logged last.</summary>
    public List<ConnectorLogEntry> RecentLogs { get; set; } = [];
}

/// <summary>
/// Individual connector task health.
/// </summary>
public sealed class ConnectorTaskHealth
{
    /// <summary>Number of the task.</summary>
    public int TaskId { get; set; }

    /// <summary>State it is in.</summary>
    public string State { get; set; } = "";

    /// <summary>Worker it runs on.</summary>
    public string WorkerId { get; set; } = "";

    /// <summary>Records that went through.</summary>
    public long RecordsProcessed { get; set; }

    /// <summary>How often it failed.</summary>
    public long ErrorCount { get; set; }

    /// <summary>When it failed last; null when it never did.</summary>
    public DateTimeOffset? LastErrorAt { get; set; }

    /// <summary>Why it failed last; null when it never did.</summary>
    public string? LastErrorMessage { get; set; }
}

/// <summary>
/// Connector log entry.
/// </summary>
public sealed class ConnectorLogEntry
{
    /// <summary>When it was logged.</summary>
    public DateTimeOffset Timestamp { get; set; }

    /// <summary>How much it matters, such as <c>INFO</c>.</summary>
    public string Level { get; set; } = "INFO";

    /// <summary>What was logged.</summary>
    public string Message { get; set; } = "";

    /// <summary>Task that logged it; null for the connector itself.</summary>
    public string? TaskId { get; set; }

    /// <summary>The exception that was logged with it.</summary>
    public string? Exception { get; set; }
}

/// <summary>
/// Auto-restart configuration for a connector.
/// </summary>
public sealed class ConnectorAutoRestartConfig
{
    /// <summary>Whether failed connectors are restarted by themselves.</summary>
    public bool Enabled { get; set; }

    /// <summary>How often it is tried.</summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>Seconds between two tries.</summary>
    public int BackoffSeconds { get; set; } = 60;

    /// <summary>Whether only the tasks that failed are restarted.</summary>
    public bool RestartOnlyFailed { get; set; } = true;
}
