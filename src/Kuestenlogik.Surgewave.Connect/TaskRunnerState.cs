namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// State of a task runner.
/// </summary>
public enum TaskRunnerState
{
    /// <summary>No worker runs it.</summary>
    Unassigned,

    /// <summary>It is running.</summary>
    Running,

    /// <summary>It is stopped on request, and can go on.</summary>
    Paused,

    /// <summary>It has stopped because of an error.</summary>
    Failed
}
