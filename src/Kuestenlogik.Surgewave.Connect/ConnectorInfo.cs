namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// Information about a connector.
/// </summary>
public sealed class ConnectorInfo
{
    /// <summary>The name of the connector.</summary>
    public required string Name { get; init; }

    /// <summary>The type name of the connector.</summary>
    public required string Type { get; init; }

    /// <summary>The state of the connector.</summary>
    public required string State { get; init; }

    /// <summary>The worker the connector runs on.</summary>
    public required string WorkerId { get; init; }

    /// <summary>The configuration of the connector.</summary>
    public required IDictionary<string, string> Config { get; init; }

    /// <summary>The tasks of the connector.</summary>
    public required List<TaskStatus> Tasks { get; init; }
}
