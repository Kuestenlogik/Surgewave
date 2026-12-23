namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL operation.
/// </summary>
public enum AclOperation : byte
{
    /// <summary>In a filter: any operation.</summary>
    Any = 0,

    /// <summary>Every operation.</summary>
    All = 1,

    /// <summary>Reading records, or committing offsets for a group.</summary>
    Read = 2,

    /// <summary>Writing records.</summary>
    Write = 3,

    /// <summary>Creating the resource.</summary>
    Create = 4,

    /// <summary>Deleting the resource.</summary>
    Delete = 5,

    /// <summary>Changing the resource.</summary>
    Alter = 6,

    /// <summary>Seeing that the resource exists, and its state.</summary>
    Describe = 7,

    /// <summary>The operations between the brokers of a cluster.</summary>
    ClusterAction = 8,

    /// <summary>Reading the configuration of the resource.</summary>
    DescribeConfigs = 9,

    /// <summary>Changing the configuration of the resource.</summary>
    AlterConfigs = 10,

    /// <summary>Producing with an idempotent producer.</summary>
    IdempotentWrite = 11
}
