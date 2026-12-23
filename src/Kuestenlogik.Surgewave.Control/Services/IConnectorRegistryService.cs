using System.Diagnostics.CodeAnalysis;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Lists the kinds of connectors the broker offers, with their settings.</summary>
public interface IConnectorRegistryService
{
    /// <summary>The kinds of connectors the broker offers.</summary>
    Task<IReadOnlyList<ConnectorTypeInfo>> GetConnectorTypesAsync(CancellationToken cancellationToken = default);

    /// <summary>The settings of a kind of connector; null when it is not known.</summary>
    Task<ConnectorConfigSchema?> GetConfigSchemaAsync(string connectorType, CancellationToken cancellationToken = default);
}

/// <summary>A kind of connector.</summary>
public record ConnectorTypeInfo
{
    /// <summary>Class name of the connector.</summary>
    public required string Type { get; init; }

    /// <summary>Name to show.</summary>
    public required string Name { get; init; }

    /// <summary>Group it is listed in.</summary>
    public required string Category { get; init; }

    /// <summary>Whether it brings records in.</summary>
    public bool IsSource { get; init; }

    /// <summary>Whether it takes records out.</summary>
    public bool IsSink { get; init; }

    /// <summary>What it does.</summary>
    public string? Description { get; init; }

    /// <summary>Version of the plugin it comes from.</summary>
    public string? Version { get; init; }

    /// <summary>Who made it.</summary>
    public string? Author { get; init; }

    /// <summary>Where its documentation is.</summary>
    [SuppressMessage("Design", "CA1056:URI-like properties should not be strings")]
    public string? DocumentationUrl { get; init; }

    /// <summary>Where its license is.</summary>
    [SuppressMessage("Design", "CA1056:URI-like properties should not be strings")]
    public string? LicenseUrl { get; init; }

    /// <summary>Words to find it by.</summary>
    public string[]? Tags { get; init; }

    /// <summary>Icon to show for it.</summary>
    public string? Icon { get; init; }

    /// <summary>
    /// Worker IDs that can run this connector type. Empty means local-only.
    /// </summary>
    public string[]? AvailableOnWorkers { get; init; }

    /// <summary>
    /// Whether this connector type is available locally (in-process).
    /// </summary>
    public bool IsLocal { get; init; } = true;

    /// <summary>
    /// Worker availability summary: "Local", "Remote", or "Local + Remote".
    /// </summary>
    public string AvailabilityLabel => (IsLocal, AvailableOnWorkers?.Length > 0) switch
    {
        (true, true) => "Local + Remote",
        (true, false) => "Local",
        (false, true) => "Remote",
        _ => "Local"
    };
}

/// <summary>The settings of a kind of connector.</summary>
public record ConnectorConfigSchema
{
    /// <summary>Class name of the connector.</summary>
    public required string Type { get; init; }

    /// <summary>Its settings.</summary>
    public required List<ConfigKeyInfo> Keys { get; init; }
}

/// <summary>A setting of a connector.</summary>
public record ConfigKeyInfo
{
    /// <summary>Name of the setting.</summary>
    public required string Name { get; init; }

    /// <summary>Kind of value it takes.</summary>
    public required string Type { get; init; }

    /// <summary>Value it has when it is not set; null for none.</summary>
    public string? DefaultValue { get; init; }

    /// <summary>What it does.</summary>
    public string? Documentation { get; init; }

    /// <summary>How much it matters: high, medium or low.</summary>
    public required string Importance { get; init; }

    /// <summary>Whether it has to be set.</summary>
    public bool IsRequired { get; init; }

    /// <summary>Kind of input it is edited with; null picks one by its type.</summary>
    public string? Editor { get; init; }

    /// <summary>Language the editor highlights.</summary>
    public string? EditorLanguage { get; init; }

    /// <summary>Values to choose from; null when any will do.</summary>
    public string[]? Options { get; init; }
}
