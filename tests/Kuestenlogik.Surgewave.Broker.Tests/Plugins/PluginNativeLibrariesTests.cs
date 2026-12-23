using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Broker.Plugins;
using Kuestenlogik.Surgewave.Plugins;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.Plugins;

/// <summary>
/// A plugin whose assembly calls into a native library that only the plugin has.
/// </summary>
public sealed class PluginNativeLibrariesTests : IDisposable
{
    private readonly string _plugins = Path.Combine(Path.GetTempPath(), $"sw-native-{Guid.NewGuid():N}");

    public void Dispose()
    {
        // Windows keeps the files of loaded assemblies and libraries locked.
        try { Directory.Delete(_plugins, recursive: true); } catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
    }

    [Theory]
    [InlineData("")]
    [InlineData("deps")]
    public void AnAssemblyOfThePlugin_CallsTheNativeLibraryOfThePlugin(string directory)
    {
        // A name of its own, so that nothing but the plugin directory can have it.
        var library = $"swnative{Guid.NewGuid():N}";
        var plugin = Path.Combine(_plugins, "native.plugin");
        var name = $"Native{Guid.NewGuid():N}";
        Directory.CreateDirectory(Path.Combine(plugin, directory));
        SaveAssemblyThatCalls(library, name, Path.Combine(plugin, directory, $"{name}.dll"));
        CopyCompressionLibraryTo(PluginNativeLibraries.Candidates(plugin, library).Last());
        File.WriteAllText(Path.Combine(plugin, "plugin.json"), JsonSerializer.Serialize(new
        {
            id = "native.plugin",
            name = "Native",
            version = "1.0.0",
            assemblies = directory.Length == 0 ? new[] { $"{name}.dll" } : [],
        }));

        BrokerPluginActivator.DiscoverIn<IPlugin>(_plugins);

        var crc = AppDomain.CurrentDomain.GetAssemblies().Single(a => a.GetName().Name == name)
            .GetType("Probe")!.GetMethod("CompressionNative_Crc32")!;
        var text = Encoding.ASCII.GetBytes("123456789");
        Assert.Equal(0xCBF43926u, crc.Invoke(null, [0u, text, text.Length]));
    }

    private static void SaveAssemblyThatCalls(string library, string name, string path)
    {
        var assembly = new PersistedAssemblyBuilder(new AssemblyName(name), typeof(object).Assembly);
        var type = assembly.DefineDynamicModule(name).DefineType("Probe", TypeAttributes.Public | TypeAttributes.Class);
        type.DefinePInvokeMethod(
                "CompressionNative_Crc32", library,
                MethodAttributes.Public | MethodAttributes.Static | MethodAttributes.PinvokeImpl,
                CallingConventions.Standard, typeof(uint), [typeof(uint), typeof(byte[]), typeof(int)],
                CallingConvention.Cdecl, CharSet.Ansi)
            .SetImplementationFlags(MethodImplAttributes.PreserveSig);
        type.CreateType();
        assembly.Save(path);
    }

    /// <summary>The compression library of .NET itself serves as the library of the plugin.</summary>
    private static void CopyCompressionLibraryTo(string path)
    {
        var library = Directory.GetFiles(RuntimeEnvironment.GetRuntimeDirectory(), "*System.IO.Compression.Native*")
            .Single(file => Path.GetExtension(file) is ".dll" or ".so" or ".dylib");
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.Copy(library, path);
    }
}
