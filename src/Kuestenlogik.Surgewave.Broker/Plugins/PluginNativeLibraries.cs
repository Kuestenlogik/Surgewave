using System.Reflection;
using System.Runtime.InteropServices;
using System.Runtime.Loader;

namespace Kuestenlogik.Surgewave.Broker.Plugins;

/// <summary>
/// Finds the native libraries a plugin brings in <c>runtimes/&lt;rid&gt;/native/</c>. The runtime does not look there for an
/// assembly that was loaded from a plugin directory: it knows such paths only from the host's own <c>.deps.json</c>.
/// </summary>
internal static class PluginNativeLibraries
{
    private static readonly Lock Gate = new();
    private static readonly HashSet<string> PluginDirectories = new(StringComparer.Ordinal);

    /// <summary>Lets the assemblies below <paramref name="pluginDirectory"/> find the native libraries of the plugin.</summary>
    public static void Register(string pluginDirectory)
    {
        if (!Directory.Exists(Path.Combine(pluginDirectory, "runtimes"))) return;

        lock (Gate)
        {
            if (PluginDirectories.Count == 0)
                AssemblyLoadContext.Default.ResolvingUnmanagedDll += Resolve;
            PluginDirectories.Add(Path.GetFullPath(pluginDirectory));
        }
    }

    private static nint Resolve(Assembly assembly, string name)
    {
        if (assembly.Location is not { Length: > 0 } location) return nint.Zero;

        string? directory;
        lock (Gate)
        {
            directory = PluginDirectories.FirstOrDefault(d => location.StartsWith(d + Path.DirectorySeparatorChar, StringComparison.Ordinal));
        }

        if (directory is null) return nint.Zero;

        foreach (var path in Candidates(directory, name))
        {
            if (File.Exists(path) && NativeLibrary.TryLoad(path, out var handle)) return handle;
        }

        return nint.Zero;
    }

    /// <summary>Where the library may be, the best match first.</summary>
    internal static IEnumerable<string> Candidates(string pluginDirectory, string name)
    {
        var system = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsMacOS() ? "osx" : "linux";
        var architecture = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        string[] files = system switch
        {
            "win" => [name, $"{name}.dll"],
            "osx" => [name, $"lib{name}.dylib", $"{name}.dylib"],
            _ => [name, $"lib{name}.so", $"{name}.so"],
        };

        // Without an architecture: a library for all of them, as DuckDB has for macOS.
        foreach (var rid in new[] { RuntimeInformation.RuntimeIdentifier, $"{system}-{architecture}", system }.Distinct())
        {
            foreach (var file in files)
                yield return Path.Combine(pluginDirectory, "runtimes", rid, "native", file);
        }
    }
}
