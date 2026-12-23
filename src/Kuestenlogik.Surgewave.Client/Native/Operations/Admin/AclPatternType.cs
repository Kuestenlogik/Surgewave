namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// ACL pattern type. The numbers are those of the broker and of Kafka.
/// </summary>
public enum AclPatternType : byte
{
    /// <summary>Not a value to send: what a field holds that was not set.</summary>
    Unknown = 0,

    /// <summary>In a filter: any pattern type.</summary>
    Any = 1,

    /// <summary>The name is compared as a whole, <c>*</c> stands for all names.</summary>
    Literal = 3,

    /// <summary>The name has to begin with the pattern.</summary>
    Prefixed = 4
}
