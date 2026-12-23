namespace Kuestenlogik.Surgewave.Plugins.Packaging;

/// <summary>
/// Result of a plugin installation operation.
/// </summary>
public sealed class PluginInstallResult
{
    /// <summary>Whether the plugin was installed.</summary>
    public bool Success { get; private init; }

    /// <summary>The manifest of the installed plugin, or <c>null</c> if it was not installed.</summary>
    public PluginManifest? Manifest { get; private init; }

    /// <summary>The directory the plugin was installed in, or <c>null</c> if it was not installed.</summary>
    public string? InstallPath { get; private init; }

    /// <summary>Why the plugin was not installed, or <c>null</c> if it was.</summary>
    public string? Error { get; private init; }

    /// <summary>Whether another version was installed before.</summary>
    public bool WasUpgrade { get; private init; }

    /// <summary>The version that was installed before, or <c>null</c> if there was none.</summary>
    public string? PreviousVersion { get; private init; }

    /// <summary>A plugin that was installed.</summary>
    public static PluginInstallResult Succeeded(PluginManifest manifest, string installPath,
        bool wasUpgrade = false, string? previousVersion = null) =>
        new()
        {
            Success = true,
            Manifest = manifest,
            InstallPath = installPath,
            WasUpgrade = wasUpgrade,
            PreviousVersion = previousVersion
        };

    /// <summary>A plugin that was not installed, with the reason.</summary>
    public static PluginInstallResult Failed(string error) =>
        new() { Success = false, Error = error };
}
