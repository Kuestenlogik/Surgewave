namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>Whether a request of a tenant is allowed.</summary>
public sealed record TenantValidationResult(bool IsValid, string? ErrorMessage = null)
{
    /// <summary>It is allowed.</summary>
    public static readonly TenantValidationResult Success = new(true);

    /// <summary>It is not allowed.</summary>
    public static TenantValidationResult Fail(string message) => new(false, message);
}
