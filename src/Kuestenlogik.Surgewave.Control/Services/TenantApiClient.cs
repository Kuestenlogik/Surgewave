namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Tenants and their namespaces, from the broker's <c>/api/tenants</c>. A plugin of the broker provides it (#35).</summary>
public interface ITenantApiClient
{
    /// <summary>The tenants with the number of their namespaces, or null where the broker has no tenants.</summary>
    Task<IReadOnlyList<TenantInfo>?> ListAsync(CancellationToken ct = default);

    /// <summary>Creates a tenant.</summary>
    Task CreateAsync(NewTenant tenant, CancellationToken ct = default);

    /// <summary>Deletes a tenant.</summary>
    Task DeleteAsync(string id, CancellationToken ct = default);

    /// <summary>The namespaces of a tenant.</summary>
    Task<IReadOnlyList<NamespaceInfo>> ListNamespacesAsync(string tenantId, CancellationToken ct = default);

    /// <summary>Creates a namespace in a tenant.</summary>
    Task CreateNamespaceAsync(string tenantId, string name, NewNamespacePolicy policy, CancellationToken ct = default);

    /// <summary>Deletes a namespace of a tenant.</summary>
    Task DeleteNamespaceAsync(string tenantId, string name, CancellationToken ct = default);

    /// <summary>What a tenant may use, and what it uses.</summary>
    Task<TenantQuotaInfo> GetQuotaAsync(string tenantId, CancellationToken ct = default);
}

/// <summary>A tenant.</summary>
public sealed record TenantInfo(string Id, string Name, bool Enabled, IReadOnlyList<string>? AdminPrincipals, TenantLimits? Quota)
{
    /// <summary>How many namespaces it has, null where the broker did not say.</summary>
    public int? NamespaceCount { get; init; }
}

/// <summary>What a tenant may have at most.</summary>
public sealed record TenantLimits(int MaxNamespaces, int MaxTopicsPerNamespace);

/// <summary>A tenant to be created.</summary>
public sealed record NewTenant(string Id, string Name, IReadOnlyList<string> AdminPrincipals, bool Enabled = true);

/// <summary>A namespace of a tenant.</summary>
public sealed record NamespaceInfo(string Name, bool Enabled, NamespacePolicyInfo? Policy);

/// <summary>What holds for the topics of a namespace.</summary>
public sealed record NamespacePolicyInfo(TimeSpan? RetentionPeriod, int DefaultPartitions, int DefaultReplicationFactor, IReadOnlyList<string>? AllowedPrincipals);

/// <summary>What is to hold for the topics of a new namespace.</summary>
public sealed record NewNamespacePolicy(TimeSpan? RetentionPeriod, int DefaultPartitions, int DefaultReplicationFactor, IReadOnlyList<string> AllowedPrincipals);

/// <summary>Whether a tenant has room for another namespace, and what it uses.</summary>
public sealed record TenantQuotaInfo(bool Allowed, string? Reason, TenantUsage? Usage);

/// <summary>What a tenant uses.</summary>
public sealed record TenantUsage(int NamespaceCount, int TopicCount);

/// <inheritdoc cref="ITenantApiClient"/>
public sealed class TenantApiClient(HttpClient http) : ITenantApiClient
{
    private const string BasePath = "api/tenants";

    /// <inheritdoc/>
    public async Task<IReadOnlyList<TenantInfo>?> ListAsync(CancellationToken ct = default)
    {
        if (await PluginBackend.ListAsync<TenantInfo>(http, BasePath, ct).ConfigureAwait(false) is not { } tenants)
            return null;
        // The number of namespaces is with the usage, not with the tenant.
        return await Task.WhenAll(tenants.Select(async tenant =>
        {
            var quota = await GetQuotaAsync(tenant.Id, ct).ConfigureAwait(false);
            return tenant with { NamespaceCount = quota.Usage?.NamespaceCount };
        })).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public Task CreateAsync(NewTenant tenant, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Post, BasePath, tenant, ct);

    /// <inheritdoc/>
    public Task DeleteAsync(string id, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Delete, Of(id), null, ct);

    /// <inheritdoc/>
    public async Task<IReadOnlyList<NamespaceInfo>> ListNamespacesAsync(string tenantId, CancellationToken ct = default) =>
        await PluginBackend.GetAsync<IReadOnlyList<NamespaceInfo>>(http, $"{Of(tenantId)}/namespaces", ct).ConfigureAwait(false);

    /// <inheritdoc/>
    public Task CreateNamespaceAsync(string tenantId, string name, NewNamespacePolicy policy, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Post, $"{Of(tenantId)}/namespaces", new { tenantId, name, policy }, ct);

    /// <inheritdoc/>
    public Task DeleteNamespaceAsync(string tenantId, string name, CancellationToken ct = default) =>
        PluginBackend.SendAsync(http, HttpMethod.Delete, $"{Of(tenantId)}/namespaces/{Uri.EscapeDataString(name)}", null, ct);

    /// <inheritdoc/>
    public Task<TenantQuotaInfo> GetQuotaAsync(string tenantId, CancellationToken ct = default) =>
        PluginBackend.GetAsync<TenantQuotaInfo>(http, $"{Of(tenantId)}/quota", ct);

    private static string Of(string id) => $"{BasePath}/{Uri.EscapeDataString(id)}";
}
