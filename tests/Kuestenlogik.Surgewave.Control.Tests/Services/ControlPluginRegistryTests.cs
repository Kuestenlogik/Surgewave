using Kuestenlogik.Surgewave.Control.Services;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

/// <summary>
/// The plugins Control finds in a directory: one that comes with assemblies of its own is loaded with them, and one that
/// comes with a copy of an assembly of Control's still is one of Control's plugins.
/// </summary>
public sealed class ControlPluginRegistryTests : IDisposable
{
    private readonly string _plugins = Directory.CreateTempSubdirectory("surgewave-control-plugins-").FullName;

    public void Dispose()
    {
        try
        {
            Directory.Delete(_plugins, recursive: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Windows keeps a loaded assembly's file; the directory is a temporary one.
        }
    }

    [Fact]
    public void APluginWithAnAssemblyOfItsOwnIsLoadedWithIt()
    {
        var directory = Path.Combine(_plugins, "with-dependency");
        var words = Compile(directory, "Sample.Words", "namespace Sample; public class Titled { public static string Title => \"From the dependency\"; }");
        Compile(directory, "Sample.ControlPlugin", PluginSource("Titled", "Titled.Title"), words);

        var registry = Discover();

        Assert.Single(registry.Plugins);
        Assert.Equal("From the dependency", Assert.Single(registry.NavItems).Title);
        Assert.Equal("Sample.ControlPlugin", Assert.Single(registry.PageAssemblies).GetName().Name);
    }

    [Fact]
    public void ACopyOfAnAssemblyControlHasDoesNotKeepThePluginOut()
    {
        var directory = Path.Combine(_plugins, "with-copy");
        Compile(directory, "Sample.Copying", PluginSource("object", "\"With a copy\""));
        var contract = typeof(IControlPlugin).Assembly.Location;
        File.Copy(contract, Path.Combine(directory, Path.GetFileName(contract)));

        Assert.Equal("With a copy", Assert.Single(Discover().NavItems).Title);
    }

    [Fact]
    public void WhatIsNoAssemblyOrLacksOneIsPassedOver()
    {
        var directory = Path.Combine(_plugins, "broken");
        var words = Compile(directory, "Sample.Missing", "namespace Sample; public class Titled { public static string Title => \"\"; }");
        Compile(directory, "Sample.Broken", PluginSource("Titled", "Titled.Title"), words);
        File.Delete(words);
        File.WriteAllText(Path.Combine(directory, "native.dll"), "no assembly");
        Compile(Path.Combine(_plugins, "whole"), "Sample.Whole", PluginSource("object", "\"Whole\""));

        Assert.Equal("Whole", Assert.Single(Discover().NavItems).Title);
    }

    private ControlPluginRegistry Discover()
    {
        var registry = new ControlPluginRegistry();
        registry.DiscoverPlugins(_plugins, NullLogger<ControlPluginRegistry>.Instance);
        return registry;
    }

    // Derived from a class of the dependency, so that not even the type can be read without it.
    private static string PluginSource(string baseClass, string title) => $$"""
        using System.Collections.Generic;
        using System.Reflection;
        using Kuestenlogik.Surgewave.Plugins;
        namespace Sample;
        public sealed class Plugin : {{baseClass}}, IControlPlugin
        {
            public string FeatureId => "sample";
            public string DisplayName => "Sample";
            public IEnumerable<ControlNavItem> GetNavItems() => new[] { new ControlNavItem({{title}}, "/sample", "icon") };
            public Assembly PageAssembly => typeof(Plugin).Assembly;
        }
        """;

    private static string Compile(string directory, string name, string source, params string[] references)
    {
        Directory.CreateDirectory(directory);
        var path = Path.Combine(directory, $"{name}.dll");
        var platform = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator);
        var result = CSharpCompilation.Create(
            name,
            [CSharpSyntaxTree.ParseText(source, cancellationToken: TestContext.Current.CancellationToken)],
            platform.Concat(references).Select(file => MetadataReference.CreateFromFile(file)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary)).Emit(path, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success, string.Join('\n', result.Diagnostics));
        return path;
    }
}
