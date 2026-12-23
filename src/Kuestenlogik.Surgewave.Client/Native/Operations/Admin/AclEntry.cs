namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL entry.
/// </summary>
public record AclEntry
{
    /// <summary>The type of the resource the entry is about.</summary>
    public AclResourceType ResourceType { get; init; }

    /// <summary>The name of the resource, or what it has to begin with.</summary>
    public string ResourceName { get; init; } = string.Empty;

    /// <summary>How the name of the resource is compared.</summary>
    public AclPatternType PatternType { get; init; }

    /// <summary>The principal the entry is about, such as <c>User:alice</c>.</summary>
    public string Principal { get; init; } = string.Empty;

    /// <summary>The address the principal connects from, or <c>*</c> for any.</summary>
    public string Host { get; init; } = string.Empty;

    /// <summary>The operation the entry is about.</summary>
    public AclOperation Operation { get; init; }

    /// <summary>Whether the operation is allowed or denied.</summary>
    public AclPermission Permission { get; init; }
}
