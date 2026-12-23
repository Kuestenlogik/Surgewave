using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Marketplace.Models;

/// <summary>
/// Metadata for a published plugin package in the marketplace.
/// </summary>
public sealed class PackageMetadata
{
    /// <summary>The id of the package.</summary>
    [JsonPropertyName("id")]
    public required string Id { get; init; }

    /// <summary>The version of the package.</summary>
    [JsonPropertyName("version")]
    public required string Version { get; set; }

    /// <summary>The display name of the package.</summary>
    [JsonPropertyName("name")]
    public required string Name { get; set; }

    /// <summary>What the package is for.</summary>
    [JsonPropertyName("description")]
    public string? Description { get; set; }

    /// <summary>Who wrote the package.</summary>
    [JsonPropertyName("authors")]
    public string[]? Authors { get; set; }

    /// <summary>Words the package is found by.</summary>
    [JsonPropertyName("tags")]
    public string[]? Tags { get; set; }

    /// <summary>The license of the package.</summary>
    [JsonPropertyName("license")]
    public string? License { get; set; }

    /// <summary>The website of the package.</summary>
    [JsonPropertyName("projectUrl")]
    public string? ProjectUrl { get; set; }

    /// <summary>The icon of the package.</summary>
    [JsonPropertyName("iconUrl")]
    public string? IconUrl { get; set; }

    /// <summary>How often the package was downloaded.</summary>
    [JsonPropertyName("downloadCount")]
    public long DownloadCount { get; set; }

    /// <summary>When the package was published.</summary>
    [JsonPropertyName("publishedAt")]
    public DateTimeOffset PublishedAt { get; set; }

    /// <summary>Whether the package shows up in searches.</summary>
    [JsonPropertyName("listed")]
    public bool Listed { get; set; } = true;

    /// <summary>The SHA-256 hash of the package.</summary>
    [JsonPropertyName("sha256")]
    public string? Sha256 { get; set; }

    /// <summary>The size of the package, in bytes.</summary>
    [JsonPropertyName("packageSize")]
    public long PackageSize { get; set; }

    /// <summary>The assemblies in the package.</summary>
    [JsonPropertyName("assemblies")]
    public string[]? Assemblies { get; set; }

    /// <summary>All published versions of the package.</summary>
    [JsonPropertyName("allVersions")]
    public List<string> AllVersions { get; set; } = [];

    /// <summary>
    /// Whether the package carries a cryptographic signature that the marketplace has verified.
    /// <c>false</c> for unsigned uploads (permitted when <c>Surgewave:Marketplace:RequireSignedUploads</c>
    /// is false) — in that case <see cref="SignerIdentity"/> and <see cref="SignerProvider"/> are null.
    /// </summary>
    [JsonPropertyName("isSigned")]
    public bool IsSigned { get; set; }

    /// <summary>
    /// Human-readable identity of the signer (public key filename for builtin-ecdsa, cert subject
    /// common name for sealbolt). Populated only when <see cref="IsSigned"/> is <c>true</c>.
    /// </summary>
    [JsonPropertyName("signerIdentity")]
    public string? SignerIdentity { get; set; }

    /// <summary>
    /// Name of the <see cref="Kuestenlogik.Surgewave.Plugins.Packaging.ISppSignerProvider"/> that verified the
    /// signature, e.g. "builtin-ecdsa" or "sealbolt". Null when unsigned.
    /// </summary>
    [JsonPropertyName("signerProvider")]
    public string? SignerProvider { get; set; }

    /// <summary>
    /// Whether the <c>.swpkg</c> ships a CycloneDX Software Bill of Materials (<c>sbom.json</c>).
    /// When <c>true</c>, the document is served from
    /// <c>/api/v1/packages/{id}/{version}/sbom</c>.
    /// </summary>
    [JsonPropertyName("hasSbom")]
    public bool HasSbom { get; set; }
}

/// <summary>
/// Overall marketplace statistics.
/// </summary>
public sealed class PackageStatistics
{
    /// <summary>The packages in the marketplace.</summary>
    public int TotalPackages { get; init; }

    /// <summary>The downloads of all packages together.</summary>
    public long TotalDownloads { get; init; }

    /// <summary>The versions of all packages together.</summary>
    public int TotalVersions { get; init; }
}
