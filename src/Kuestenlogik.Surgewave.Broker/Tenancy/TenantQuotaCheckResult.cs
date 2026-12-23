namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>Whether a request fits a tenant's quota.</summary>
public enum TenantQuotaCheckResult
{
    /// <summary>It fits.</summary>
    Allowed,

    /// <summary>It is too much for now; try again later.</summary>
    Throttled,  // Temporarily over quota, should retry after delay

    /// <summary>It is more than the tenant may ever use.</summary>
    Rejected    // Hard limit exceeded, reject request
}
