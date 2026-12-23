namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Data products, from the broker's <c>/api/data-mesh</c>. A plugin of the broker provides it (#36).</summary>
public interface IDataMeshApiClient
{
    /// <summary>The data products, or null where the broker has no catalog of them.</summary>
    Task<IReadOnlyList<DataProductInfo>?> ListAsync(CancellationToken ct = default);

    /// <summary>Registers a data product.</summary>
    Task RegisterAsync(NewDataProduct product, CancellationToken ct = default);

    /// <summary>Offers the product to others.</summary>
    Task PublishAsync(string id, CancellationToken ct = default);

    /// <summary>Marks the product as one not to build on any more.</summary>
    Task DeprecateAsync(string id, CancellationToken ct = default);

    /// <summary>Deletes the product.</summary>
    Task DeleteAsync(string id, CancellationToken ct = default);

    /// <summary>Holds the product against its contract.</summary>
    Task<ContractValidationInfo> ValidateAsync(string id, CancellationToken ct = default);
}

/// <summary>Where a data product is in its life.</summary>
public enum DataProductStatus
{
    /// <summary>Being worked on, not offered yet.</summary>
    Draft,

    /// <summary>Offered to others.</summary>
    Published,

    /// <summary>Still there, though nothing new should build on it.</summary>
    Deprecated,

    /// <summary>No longer offered.</summary>
    Archived,
}

/// <summary>A topic with an owner and, where there is one, a contract.</summary>
public sealed record DataProductInfo(
    string Id,
    string Name,
    string? Description,
    string TopicName,
    string Owner,
    string? Domain,
    DataProductStatus Status,
    DataContractInfo? Contract,
    IReadOnlyDictionary<string, string>? Tags,
    IReadOnlyList<string>? Consumers,
    DataQualityInfo? LatestQuality);

/// <summary>What the owner of a data product promises.</summary>
public sealed record DataContractInfo(string? SchemaSubject, string? ContactEmail);

/// <summary>What was measured last.</summary>
public sealed record DataQualityInfo(double OverallScore, bool MeetsSlo);

/// <summary>A data product to be registered.</summary>
public sealed record NewDataProduct(
    string Id, string Name, string? Description, string TopicName, string Owner, string? Domain, DataContractInfo? Contract);

/// <summary>What holding a product against its contract found.</summary>
public sealed record ContractValidationInfo(bool IsValid, IReadOnlyList<string>? Violations);

/// <inheritdoc cref="IDataMeshApiClient"/>
public sealed class DataMeshApiClient(HttpClient http) : IDataMeshApiClient
{
    private const string Products = "api/data-mesh/products";

    /// <inheritdoc/>
    public Task<IReadOnlyList<DataProductInfo>?> ListAsync(CancellationToken ct = default) =>
        PluginBackend.ListAsync<DataProductInfo>(http, Products, ct);

    /// <inheritdoc/>
    public Task RegisterAsync(NewDataProduct product, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Post, Products, product, ct);

    /// <inheritdoc/>
    public Task PublishAsync(string id, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Post, $"{Of(id)}/publish", null, ct);

    /// <inheritdoc/>
    public Task DeprecateAsync(string id, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Post, $"{Of(id)}/deprecate", null, ct);

    /// <inheritdoc/>
    public Task DeleteAsync(string id, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Delete, Of(id), null, ct);

    /// <inheritdoc/>
    public Task<ContractValidationInfo> ValidateAsync(string id, CancellationToken ct = default) =>
        PluginBackend.SendAsync<ContractValidationInfo>(http, HttpMethod.Post, $"{Of(id)}/validate", null, ct);

    private static string Of(string id) => $"{Products}/{Uri.EscapeDataString(id)}";
}
