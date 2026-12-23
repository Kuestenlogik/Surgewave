namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>State a tenant is in.</summary>
public enum TenantState
{
    /// <summary>The tenant may read and write.</summary>
    Active,

    /// <summary>The tenant may read but not write.</summary>
    Suspended,   // Can read but not write

    /// <summary>The tenant may do nothing.</summary>
    Disabled     // No access at all
}
