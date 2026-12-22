using Kuestenlogik.Surgewave.Plugins.Packaging.Recommendations;
using Kuestenlogik.Surgewave.Plugins.Sources;

namespace Kuestenlogik.Surgewave.Plugins.Tests.Packaging;

/// <summary>
/// The catalog that ships with the CLI and Control (#135). It is found by the name of an embedded resource and bound to
/// required members, neither of which the compiler checks.
/// </summary>
public sealed class RecommendedPluginCatalogTests
{
    [Fact]
    public void EveryRecommendationIsComplete()
    {
        var catalog = RecommendedPluginCatalog.Load();

        Assert.NotEmpty(catalog);
        Assert.All(catalog, plugin =>
        {
            Assert.NotEmpty(plugin.Id);
            Assert.NotEmpty(plugin.DisplayName);
            Assert.NotEmpty(plugin.Category);
            Assert.NotEmpty(plugin.Description);
            Assert.NotEmpty(plugin.WhyRecommended);
            Assert.NotEmpty(plugin.RelevantPages);
        });
    }

    /// <summary>
    /// The id is the one in the plugin's own manifest, by which an installed plugin is recognised, and not that of a
    /// NuGet package.
    /// </summary>
    [Fact]
    public void TheAiPluginIsRecommendedByTheIdOfItsManifest()
        => Assert.Contains(RecommendedPluginCatalog.Load(), p => p.Id == "Kuestenlogik.Surgewave.AI" && p.Category == "ai");

    [Fact]
    public void EveryRecommendationComesFromASourceAFreshInstallKnows()
    {
        var sources = PluginSourceConfig.CreateDefault().Sources.Select(s => s.Name).ToList();

        Assert.All(RecommendedPluginCatalog.Load(), plugin => Assert.Contains(plugin.Source, sources));
    }

    [Theory]
    [InlineData("pipelines")]
    [InlineData("/pipelines")]
    [InlineData("Pipelines")]
    [InlineData("connectors")]
    public void ThePagesThatShowTheBannerHaveARecommendation(string page)
        => Assert.Contains(RecommendedPluginCatalog.ForPage(page), p => p.Id == "Kuestenlogik.Surgewave.AI");

    [Theory]
    [InlineData("topics")]
    [InlineData("pipelines/edit")]
    public void AnotherPageHasNone(string page) => Assert.Empty(RecommendedPluginCatalog.ForPage(page));
}
