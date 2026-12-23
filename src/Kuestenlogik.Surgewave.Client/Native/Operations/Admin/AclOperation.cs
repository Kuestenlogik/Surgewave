namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL operation. The numbers are those of the broker and of Kafka.
/// </summary>
public enum AclOperation : byte
{
    /// <summary>Not a value to send: what a field holds that was not set.</summary>
    Unknown = 0,

    /// <summary>In a filter: any operation.</summary>
    Any = 1,

    /// <summary>Every operation.</summary>
    All = 2,

    /// <summary>Reading records, or committing offsets for a group.</summary>
    Read = 3,

    /// <summary>Writing records.</summary>
    Write = 4,

    /// <summary>Creating the resource.</summary>
    Create = 5,

    /// <summary>Deleting the resource.</summary>
    Delete = 6,

    /// <summary>Changing the resource.</summary>
    Alter = 7,

    /// <summary>Seeing that the resource exists, and its state.</summary>
    Describe = 8,

    /// <summary>The operations between the brokers of a cluster.</summary>
    ClusterAction = 9,

    /// <summary>Reading the configuration of the resource.</summary>
    DescribeConfigs = 10,

    /// <summary>Changing the configuration of the resource.</summary>
    AlterConfigs = 11,

    /// <summary>Producing with an idempotent producer.</summary>
    IdempotentWrite = 12
}
