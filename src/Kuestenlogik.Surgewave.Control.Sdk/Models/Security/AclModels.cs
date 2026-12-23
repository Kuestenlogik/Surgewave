namespace Kuestenlogik.Surgewave.Control.Models.Security;

/// <summary>
/// ACL entry response from the API.
/// </summary>
public sealed record AclEntryModel(
    string Principal,
    string Host,
    AclResourceType ResourceType,
    AclPatternType PatternType,
    string ResourceName,
    AclOperation Operation,
    AclPermission Permission);

/// <summary>
/// Request to create a new ACL entry.
/// </summary>
public sealed record CreateAclRequest(
    string Principal,
    AclResourceType ResourceType,
    string ResourceName,
    AclOperation Operation,
    AclPermission Permission,
    string? Host = "*",
    AclPatternType? PatternType = AclPatternType.Literal);

/// <summary>
/// Response for delete ACLs operation.
/// </summary>
public sealed record AclDeleteResult(int DeletedCount);

/// <summary>
/// Resource types that can be protected by ACLs.
/// </summary>
public enum AclResourceType
{
    /// <summary>A kind this version of Control does not know.</summary>
    Unknown = 0,

    /// <summary>Any kind; only for finding entries.</summary>
    Any = 1,

    /// <summary>A topic.</summary>
    Topic = 2,

    /// <summary>A consumer group.</summary>
    Group = 3,

    /// <summary>The cluster.</summary>
    Cluster = 4,

    /// <summary>A transactional id.</summary>
    TransactionalId = 5,

    /// <summary>A delegation token.</summary>
    DelegationToken = 6
}

/// <summary>
/// Pattern types for matching resource names.
/// </summary>
public enum AclPatternType
{
    /// <summary>A kind this version of Control does not know.</summary>
    Unknown = 0,

    /// <summary>Any kind; only for finding entries.</summary>
    Any = 1,

    /// <summary>Whatever applies to the name; only for finding entries.</summary>
    Match = 2,

    /// <summary>The name itself; <c>*</c> stands for all.</summary>
    Literal = 3,

    /// <summary>Names that begin with it.</summary>
    Prefixed = 4,

    /// <summary>Names that end with it.</summary>
    Suffix = 5,

    /// <summary>Names the regular expression matches.</summary>
    Regex = 6
}

/// <summary>
/// Operations that can be authorized.
/// </summary>
public enum AclOperation
{
    /// <summary>An operation this version of Control does not know.</summary>
    Unknown = 0,

    /// <summary>Any operation; only for finding entries.</summary>
    Any = 1,

    /// <summary>Every operation.</summary>
    All = 2,

    /// <summary>Reading.</summary>
    Read = 3,

    /// <summary>Writing.</summary>
    Write = 4,

    /// <summary>Creating.</summary>
    Create = 5,

    /// <summary>Deleting.</summary>
    Delete = 6,

    /// <summary>Changing.</summary>
    Alter = 7,

    /// <summary>Looking at.</summary>
    Describe = 8,

    /// <summary>What brokers ask of each other.</summary>
    ClusterAction = 9,

    /// <summary>Looking at the configuration.</summary>
    DescribeConfigs = 10,

    /// <summary>Changing the configuration.</summary>
    AlterConfigs = 11,

    /// <summary>Writing with an idempotent producer.</summary>
    IdempotentWrite = 12
}

/// <summary>
/// Permission types.
/// </summary>
public enum AclPermission
{
    /// <summary>A kind this version of Control does not know.</summary>
    Unknown = 0,

    /// <summary>Any kind; only for finding entries.</summary>
    Any = 1,

    /// <summary>Forbids it.</summary>
    Deny = 2,

    /// <summary>Allows it.</summary>
    Allow = 3
}
