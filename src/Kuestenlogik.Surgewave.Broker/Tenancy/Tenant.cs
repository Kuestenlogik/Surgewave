namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>A tenant.</summary>
public sealed class Tenant
{
    /// <summary>Id of the tenant.</summary>
    public required TenantId Id { get; init; }

    /// <summary>Name to show for the tenant.</summary>
    public required string DisplayName { get; init; }

    /// <summary>State the tenant is in.</summary>
    public TenantState State { get; set; } = TenantState.Active;

    /// <summary>What the tenant may do and use.</summary>
    public TenantPolicy Policy { get; set; } = new();

    /// <summary>When the tenant was created.</summary>
    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;

    /// <summary>When the tenant was suspended; null when it is not.</summary>
    public DateTime? SuspendedAt { get; set; }

    /// <summary>Anything else worth knowing.</summary>
    public Dictionary<string, string> Metadata { get; init; } = [];
}
