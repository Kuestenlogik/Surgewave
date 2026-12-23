namespace Kuestenlogik.Surgewave.Plugins.Packaging;

/// <summary>
/// Represents a plugin installed on disk.
/// </summary>
public sealed class InstalledPlugin
{
    /// <summary>The id of the plugin.</summary>
    public required string Id { get; init; }

    /// <summary>The display name of the plugin.</summary>
    public required string Name { get; init; }

    /// <summary>The installed version.</summary>
    public required string Version { get; init; }

    /// <summary>The directory the plugin is installed in.</summary>
    public required string InstallPath { get; init; }

    /// <summary>The manifest the package came with.</summary>
    public required PluginManifest Manifest { get; init; }
}
