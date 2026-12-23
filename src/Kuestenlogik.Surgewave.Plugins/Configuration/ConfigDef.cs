namespace Kuestenlogik.Surgewave.Plugins.Configuration;

/// <summary>
/// Configuration definition for plugins and pipeline nodes.
/// </summary>
public sealed class ConfigDef
{
    private readonly List<ConfigKey> _keys = [];

    /// <summary>The keys defined so far, in the order they were defined.</summary>
    public IReadOnlyList<ConfigKey> Keys => _keys;

    /// <summary>Defines an optional key with its default value.</summary>
    public ConfigDef Define(string name, ConfigType type, object? defaultValue, Importance importance, string documentation)
    {
        _keys.Add(new ConfigKey(name, type, defaultValue, importance, documentation));
        return this;
    }

    /// <summary>Defines a required key.</summary>
    public ConfigDef Define(string name, ConfigType type, Importance importance, string documentation)
    {
        return Define(name, type, null, importance, documentation);
    }

    /// <summary>Defines an optional key with its default value and the editor the UI shows for it.</summary>
    public ConfigDef Define(string name, ConfigType type, object? defaultValue, Importance importance,
        string documentation, EditorHint editor, string? editorLanguage = null, string[]? options = null)
    {
        _keys.Add(new ConfigKey(name, type, defaultValue, importance, documentation, editor, editorLanguage, options));
        return this;
    }

    /// <summary>Defines a required key and the editor the UI shows for it.</summary>
    public ConfigDef Define(string name, ConfigType type, Importance importance,
        string documentation, EditorHint editor, string? editorLanguage = null, string[]? options = null)
    {
        return Define(name, type, null, importance, documentation, editor, editorLanguage, options);
    }
}
