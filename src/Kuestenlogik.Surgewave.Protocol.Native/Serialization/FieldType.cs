namespace Kuestenlogik.Surgewave.Protocol.Native.Serialization;

/// <summary>
/// Supported field types for payload serialization.
/// </summary>
public enum FieldType
{
    /// <summary>A signed byte.</summary>
    Int8,

    /// <summary>A byte.</summary>
    UInt8,

    /// <summary>A signed number of 2 bytes.</summary>
    Int16,

    /// <summary>A number of 2 bytes.</summary>
    UInt16,

    /// <summary>A signed number of 4 bytes.</summary>
    Int32,

    /// <summary>A number of 4 bytes.</summary>
    UInt32,

    /// <summary>A signed number of 8 bytes.</summary>
    Int64,

    /// <summary>A number of 8 bytes.</summary>
    UInt64,

    /// <summary>Text.</summary>
    String,

    /// <summary>Text or null.</summary>
    NullableString,

    /// <summary>Bytes with their length in front.</summary>
    Bytes,

    /// <summary>True or false.</summary>
    Bool,

    /// <summary>Several values with their number in front.</summary>
    Array,

    /// <summary>Another payload.</summary>
    Nested
}
