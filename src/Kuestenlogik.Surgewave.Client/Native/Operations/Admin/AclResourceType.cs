namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL resource type. The numbers are those of the broker and of Kafka.
/// </summary>
public enum AclResourceType : byte
{
    /// <summary>Not a value to send: what a field holds that was not set.</summary>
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
