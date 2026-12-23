namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// Resource types that can be protected by ACLs
/// </summary>
public enum AclResourceType
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any resource type.</summary>
    Any = 1,

    /// <summary>A topic.</summary>
    Topic = 2,

    /// <summary>A consumer group.</summary>
    Group = 3,

    /// <summary>The cluster itself.</summary>
    Cluster = 4,

    /// <summary>The transactional id of a producer.</summary>
    TransactionalId = 5,

    /// <summary>A delegation token.</summary>
    DelegationToken = 6
}
