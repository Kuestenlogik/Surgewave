namespace Kuestenlogik.Surgewave.Plugins.Repository;

/// <summary>
/// Result of a package publish operation.
/// </summary>
public sealed record PackagePublishResult
{
    /// <summary>Whether the package was published.</summary>
    public bool Success { get; init; }

    /// <summary>The id of the published package, or <c>null</c> if it was not published.</summary>
    public string? PackageId { get; init; }

    /// <summary>The version of the published package, or <c>null</c> if it was not published.</summary>
    public string? Version { get; init; }

    /// <summary>Where the package lies in the registry, or <c>null</c> if it was not published.</summary>
    public string? RegistryPath { get; init; }

    /// <summary>Why the package was not published, or <c>null</c> if it was.</summary>
    public string? Error { get; init; }

    /// <summary>What the publisher noticed that did not stop it.</summary>
    public IReadOnlyList<string> Warnings { get; init; } = [];

    /// <summary>A package that was published.</summary>
    public static PackagePublishResult Succeeded(string packageId, string version, string registryPath, IReadOnlyList<string>? warnings = null) =>
        new()
        {
            Success = true,
            PackageId = packageId,
            Version = version,
            RegistryPath = registryPath,
            Warnings = warnings ?? []
        };

    /// <summary>A package that was not published, with the reason.</summary>
    public static PackagePublishResult Failed(string error, IReadOnlyList<string>? warnings = null) =>
        new()
        {
            Success = false,
            Error = error,
            Warnings = warnings ?? []
        };
}
