using Kuestenlogik.Surgewave.Marketplace.Models;

namespace Kuestenlogik.Surgewave.Marketplace.Services;

/// <summary>
/// Abstraction for package metadata storage and retrieval.
/// </summary>
public interface IPackageMetadataService
{
    /// <summary>The metadata of the given version, or of the latest one, or <c>null</c> if there is none.</summary>
    Task<PackageMetadata?> GetAsync(string id, string? version = null, CancellationToken ct = default);

    /// <summary>The packages that match the query, page by page. Without a query all packages match.</summary>
    Task<IReadOnlyList<PackageMetadata>> SearchAsync(string? query, int skip, int take, CancellationToken ct = default);

    /// <summary>Stores the metadata of one version.</summary>
    Task SaveAsync(PackageMetadata metadata, CancellationToken ct = default);

    /// <summary>Removes the metadata of one version.</summary>
    Task DeleteAsync(string id, string version, CancellationToken ct = default);

    /// <summary>The published versions of the package.</summary>
    Task<IReadOnlyList<string>> GetVersionsAsync(string id, CancellationToken ct = default);

    /// <summary>The totals over all packages.</summary>
    Task<PackageStatistics> GetStatisticsAsync(CancellationToken ct = default);

    /// <summary>Counts one more download of the version.</summary>
    Task IncrementDownloadCountAsync(string id, string version, CancellationToken ct = default);

    /// <summary>Prepares the service, before anything else is called.</summary>
    Task InitializeAsync(CancellationToken ct = default);
}
