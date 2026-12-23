namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// Status of a task.
/// </summary>
public sealed class TaskStatus
{
    /// <summary>The number of the task within its connector.</summary>
    public int Id { get; init; }

    /// <summary>The state of the task.</summary>
    public required string State { get; init; }

    /// <summary>The worker the task runs on.</summary>
    public required string WorkerId { get; init; }

    /// <summary>The error that stopped the task, or <c>null</c>.</summary>
    public string? Trace { get; init; }
}
