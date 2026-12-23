namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL permission.
/// </summary>
public enum AclPermission : byte
{
    /// <summary>In a filter: allowed as well as denied.</summary>
    Any = 0,

    /// <summary>The operation is denied. This outweighs any entry that allows it.</summary>
    Deny = 1,

    /// <summary>The operation is allowed.</summary>
    Allow = 2
}
