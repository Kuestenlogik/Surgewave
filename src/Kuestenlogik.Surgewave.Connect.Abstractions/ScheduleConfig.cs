namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Configuration for automatic pipeline scheduling via CRON expressions.
/// </summary>
public sealed record ScheduleConfig
{
    /// <summary>When to run, as a cron expression, or <c>null</c> for no schedule.</summary>
    public string? CronExpression { get; init; }

    /// <summary>The time zone the cron expression is read in.</summary>
    public string Timezone { get; init; } = "UTC";

    /// <summary>Whether the schedule is active.</summary>
    public bool Enabled { get; init; }

    /// <summary>After how many minutes a run is stopped, or <c>null</c> for no limit.</summary>
    public int? MaxRunDurationMinutes { get; init; }

    /// <summary>When the last run started, or <c>null</c> if there was none.</summary>
    public DateTimeOffset? LastRunAt { get; init; }

    /// <summary>When the next run starts, or <c>null</c> if none is planned.</summary>
    public DateTimeOffset? NextRunAt { get; init; }

    /// <summary>When the last run ended, or <c>null</c> if none has.</summary>
    public DateTimeOffset? LastCompletedAt { get; init; }
}
