namespace Kuestenlogik.Surgewave.Plugins.Configuration;

/// <summary>
/// Importance level for configuration keys, used by the UI to order and group settings.
/// </summary>
public enum Importance
{
    /// <summary>The connector does not work well without a deliberate choice.</summary>
    High,

    /// <summary>Worth a look for most setups.</summary>
    Medium,

    /// <summary>The default is right for most setups.</summary>
    Low
}
