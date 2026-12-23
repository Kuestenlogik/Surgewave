namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>A tenant that is there from the start.</summary>
public sealed class TenantDefinition
{
    /// <summary>Id of the tenant.</summary>
    public required string Id { get; init; }

    /// <summary>Name to show for the tenant.</summary>
    public required string DisplayName { get; init; }

    /// <summary>What the tenant may do and use; null for the default.</summary>
    public TenantPolicy? Policy { get; init; }
}
