namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL pattern type.
/// </summary>
public enum AclPatternType : byte
{
    /// <summary>In a filter: any pattern type.</summary>
    Any = 0,

    /// <summary>The name is compared as a whole, <c>*</c> stands for all names.</summary>
    Literal = 1,

    /// <summary>The name has to begin with the pattern.</summary>
    Prefixed = 2
}
