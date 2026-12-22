using System.Reflection;
using System.Runtime.Loader;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// Loads the assemblies of one plugin directory. What Control has itself comes from Control, so that a plugin's pages use the
/// same components and services as Control's own; what it does not have comes from next to the plugin.
/// </summary>
internal sealed class ControlPluginLoadContext(string pluginDirectory)
    : AssemblyLoadContext(Path.GetFileName(pluginDirectory), isCollectible: false)
{
    protected override Assembly? Load(AssemblyName assemblyName)
    {
        try
        {
            return Default.LoadFromAssemblyName(assemblyName);
        }
        catch (Exception ex) when (ex is FileNotFoundException or FileLoadException)
        {
            // Control does not have it, or has an older one than the plugin was built against.
            var path = Path.Combine(pluginDirectory, assemblyName.CultureName ?? "", $"{assemblyName.Name}.dll");
            return File.Exists(path) ? LoadFromAssemblyPath(path) : null;
        }
    }
}
