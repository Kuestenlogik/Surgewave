namespace Kuestenlogik.Surgewave.Plugins.Configuration;

/// <summary>
/// Supported configuration value types.
/// </summary>
public enum ConfigType
{
    /// <summary>Text.</summary>
    String,

    /// <summary>A 32-bit integer.</summary>
    Int,

    /// <summary>A 64-bit integer.</summary>
    Long,

    /// <summary>A floating point number.</summary>
    Double,

    /// <summary><c>true</c> or <c>false</c>.</summary>
    Boolean,

    /// <summary>A list, separated by commas.</summary>
    List,

    /// <summary>The name of a type.</summary>
    Class,

    /// <summary>Text that is hidden in the UI and in logs.</summary>
    Password
}
