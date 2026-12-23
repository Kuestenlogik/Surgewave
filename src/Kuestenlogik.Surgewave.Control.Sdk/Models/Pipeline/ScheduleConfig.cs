namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>
/// Configuration for automatic pipeline scheduling (frontend model).
/// </summary>
public sealed record ScheduleConfig
{
    /// <summary>When to start, as a cron expression.</summary>
    public string? CronExpression { get; init; }

    /// <summary>Time zone the expression is meant in.</summary>
    public string Timezone { get; init; } = "UTC";

    /// <summary>Whether the schedule is on.</summary>
    public bool Enabled { get; init; }

    /// <summary>Minutes after which a run is stopped; null for no limit.</summary>
    public int? MaxRunDurationMinutes { get; init; }

    /// <summary>When it was started last; null when it never was.</summary>
    public DateTimeOffset? LastRunAt { get; init; }

    /// <summary>When it is started next; null when it will not be.</summary>
    public DateTimeOffset? NextRunAt { get; init; }

    /// <summary>When it last came to an end; null when it never did.</summary>
    public DateTimeOffset? LastCompletedAt { get; init; }
}
