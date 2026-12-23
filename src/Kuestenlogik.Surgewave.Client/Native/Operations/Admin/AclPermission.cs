namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL permission. The numbers are those of the broker and of Kafka.
/// </summary>
public enum AclPermission : byte
{
    /// <summary>Not a value to send: what a field holds that was not set.</summary>
    Unknown = 0,

    /// <summary>In a filter: allowed as well as denied.</summary>
    Any = 1,

    /// <summary>The operation is denied. This outweighs any entry that allows it.</summary>
    Deny = 2,

    /// <summary>The operation is allowed.</summary>
    Allow = 3
}
