namespace Kuestenlogik.Surgewave.Plugins.Packaging;

/// <summary>
/// Result of a plugin package validation operation.
/// </summary>
public sealed class PackageValidationResult
{
    /// <summary>Whether the package can be installed.</summary>
    public bool IsValid { get; private init; }

    /// <summary>The manifest of the package, or <c>null</c> if it could not be read.</summary>
    public PluginManifest? Manifest { get; private init; }

    /// <summary>What makes the package unusable.</summary>
    public IReadOnlyList<string> Errors { get; private init; } = [];

    /// <summary>What is worth knowing but does not stop the installation.</summary>
    public IReadOnlyList<string> Warnings { get; private init; } = [];

    /// <summary>A package that can be installed.</summary>
    public static PackageValidationResult Valid(PluginManifest manifest, List<string>? warnings = null) =>
        new()
        {
            IsValid = true,
            Manifest = manifest,
            Warnings = warnings ?? []
        };

    /// <summary>A package that cannot be installed, with the reason.</summary>
    public static PackageValidationResult Invalid(string error) =>
        new()
        {
            IsValid = false,
            Errors = [error]
        };

    /// <summary>A package that cannot be installed, with the reasons.</summary>
    public static PackageValidationResult Invalid(List<string> errors, List<string>? warnings = null) =>
        new()
        {
            IsValid = false,
            Errors = errors,
            Warnings = warnings ?? []
        };
}
