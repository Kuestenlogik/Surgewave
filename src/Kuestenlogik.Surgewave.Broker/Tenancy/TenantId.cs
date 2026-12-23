namespace Kuestenlogik.Surgewave.Broker.Tenancy;

/// <summary>
/// Strongly-typed tenant identifier. Immutable, case-insensitive comparison.
/// </summary>
public readonly record struct TenantId(string Value) : IComparable<TenantId>
{
    /// <summary>Default tenant for backward compatibility with non-tenant-aware clients.</summary>
    public static readonly TenantId Default = new("default");

    /// <summary>Whether it is the tenant of requests that belong to none.</summary>
    public bool IsDefault => string.Equals(Value, "default", StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    public int CompareTo(TenantId other) =>
        string.Compare(Value, other.Value, StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    public bool Equals(TenantId other) =>
        string.Equals(Value, other.Value, StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    public override int GetHashCode() =>
        StringComparer.OrdinalIgnoreCase.GetHashCode(Value);

    /// <inheritdoc/>
    public override string ToString() => Value;

    /// <summary>Whether the left one comes first.</summary>
    public static bool operator <(TenantId left, TenantId right) => left.CompareTo(right) < 0;

    /// <summary>Whether the left one comes later.</summary>
    public static bool operator >(TenantId left, TenantId right) => left.CompareTo(right) > 0;

    /// <summary>Whether the left one comes first or is the same.</summary>
    public static bool operator <=(TenantId left, TenantId right) => left.CompareTo(right) <= 0;

    /// <summary>Whether the left one comes later or is the same.</summary>
    public static bool operator >=(TenantId left, TenantId right) => left.CompareTo(right) >= 0;

    /// <summary>Validates tenant ID format: alphanumeric, hyphens, underscores, 1-64 chars.</summary>
    public static bool IsValid(string value) =>
        !string.IsNullOrWhiteSpace(value) &&
        value.Length <= 64 &&
        value.All(c => char.IsLetterOrDigit(c) || c == '-' || c == '_');
}
