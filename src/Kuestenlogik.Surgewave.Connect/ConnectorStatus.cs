namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// Status of a connector.
/// </summary>
public enum ConnectorStatus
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
