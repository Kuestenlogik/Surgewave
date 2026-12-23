namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL resource type.
/// </summary>
public enum AclResourceType : byte
{
    /// <summary>In a filter: any resource type.</summary>
    Any = 0,

    /// <summary>A topic.</summary>
    Topic = 1,

    /// <summary>A consumer group.</summary>
    Group = 2,

    /// <summary>The cluster itself.</summary>
    Cluster = 3,

    /// <summary>The transactional id of a producer.</summary>
    TransactionalId = 4,

    /// <summary>A delegation token.</summary>
    DelegationToken = 5
}
