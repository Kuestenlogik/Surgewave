using Kuestenlogik.Surgewave.Plugins.Repository;

namespace Kuestenlogik.Surgewave.Plugins.Marketplace;

/// <summary>
/// One entry as the wizard sees it — the underlying
/// <see cref="ConnectorPackageInfo"/> from the repository plus a
/// derived <see cref="PluginCategory"/> so the wizard does not
/// re-classify on every render.
/// </summary>
public sealed record PluginMarketplaceEntry
{
    /// <summary>The package as its repository describes it.</summary>
    public required ConnectorPackageInfo Package { get; init; }

    /// <summary>The category the package is listed under.</summary>
    public required PluginCategory Category { get; init; }

    /// <summary>The id of the package.</summary>
    public string PackageId => Package.PackageId;

    /// <summary>The version of the package.</summary>
    public string Version => Package.Version;

    /// <summary>The display name of the package.</summary>
    public string Name => Package.Name;

    /// <summary>What the package is for, in the words of its author.</summary>
    public string? Description => Package.Description;

    /// <summary>
    /// True when the package's manifest declares
    /// <c>surgewaveDependencies</c> on other plugins. Wizard uses this
    /// to decide whether the dependency-resolver fallback needs to run
    /// for this selection.
    /// </summary>
    public bool HasSurgewaveDependencies => Package.HasDependencies;
}
