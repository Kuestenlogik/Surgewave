using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Schema.Registry;
using Kuestenlogik.Surgewave.Schema.Registry.Lineage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>
/// A schema registry added with <c>builder.AddSurgewaveSchemaRegistry()</c> is the one the broker and the standalone
/// registry run (#147). It was a store alone: its API could not be mapped, and of its options only the directory had
/// an effect.
/// </summary>
public sealed class HostedSchemaRegistryTests
{
    [Fact]
    public void TheHostedRegistry_HasTheServicesItsApiAsksFor()
    {
        using var host = Build([]);

        Assert.Same(host.Services.GetRequiredService<SchemaStore>(), host.Services.GetRequiredService<ISchemaStore>());
        Assert.NotNull(host.Services.GetRequiredService<CompatibilityChecker>());
        Assert.NotNull(host.Services.GetRequiredService<SchemaImpactAnalyzer>());
    }

    [Fact]
    public void TheCompatibilityMode_IsTheOneOfTheConfiguration()
    {
        using var host = Build(new() { ["Surgewave:SchemaRegistry:CompatibilityMode"] = "FullTransitive" });

        Assert.Equal(CompatibilityMode.FullTransitive, host.Services.GetRequiredService<SchemaStore>().GlobalCompatibility);
    }

    [Fact]
    public void AModeSetLater_OutlivesTheConfiguredOne()
    {
        var directory = Directory.CreateTempSubdirectory("surgewave-registry-");
        try
        {
            Dictionary<string, string?> settings = new()
            {
                ["Surgewave:SchemaRegistry:Storage"] = "File",
                ["Surgewave:SchemaRegistry:DataDirectory"] = directory.FullName,
                ["Surgewave:SchemaRegistry:CompatibilityMode"] = "Forward",
            };
            using (var host = Build(settings))
                host.Services.GetRequiredService<SchemaStore>().GlobalCompatibility = CompatibilityMode.None;

            using var again = Build(settings);
            Assert.Equal(CompatibilityMode.None, again.Services.GetRequiredService<SchemaStore>().GlobalCompatibility);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData("CompatibilityMode", "Sideways")]
    [InlineData("Storage", "Tape")]
    public void AnUnknownValue_IsRefused(string setting, string value)
    {
        var error = Assert.Throws<InvalidOperationException>(() => Build(new() { [$"Surgewave:SchemaRegistry:{setting}"] = value }));

        Assert.Contains(value, error.Message, StringComparison.Ordinal);
    }

    private static IHost Build(Dictionary<string, string?> settings)
    {
        var builder = Host.CreateEmptyApplicationBuilder(null);
        builder.Configuration.AddInMemoryCollection(settings);
        builder.AddSurgewaveSchemaRegistry();
        // A second call changes nothing.
        builder.AddSurgewaveSchemaRegistry();
        return builder.Build();
    }
}
