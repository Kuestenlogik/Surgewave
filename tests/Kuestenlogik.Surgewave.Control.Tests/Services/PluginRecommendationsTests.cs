using Kuestenlogik.Surgewave.Control.Services;
using Kuestenlogik.Surgewave.Plugins.Packaging.Recommendations;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

/// <summary>What the onboarding banner shows (#135).</summary>
public sealed class PluginRecommendationsTests
{
    private static readonly RecommendedPlugin[] s_recommended = [Plugin("Acme.One"), Plugin("Acme.Two")];

    [Fact]
    public async Task AnInstalledPluginIsNotRecommended()
        => Assert.Equal(["Acme.Two"], await ShownAsync(installed: ["acme.one", "Other"]));

    [Fact]
    public async Task ADismissedPluginIsNotRecommendedAgain()
        => Assert.Equal(["Acme.One"], await ShownAsync(dismissed: "surgewave.recommend.dismissed.acme.two"));

    [Fact]
    public async Task ABrokerThatCannotBeAskedHasNothingInstalled()
        => Assert.Equal(
            ["Acme.One", "Acme.Two"],
            Ids(await PluginRecommendations.ToShowAsync(
                s_recommended, () => throw new HttpRequestException("connection refused"), _ => Task.FromResult(false))));

    [Fact]
    public async Task APageWithoutRecommendationsAsksNobody()
        => Assert.Empty(await PluginRecommendations.ToShowAsync(
            [], () => throw new InvalidOperationException("asked"), _ => throw new InvalidOperationException("asked")));

    [Fact]
    public void ADismissalIsKeptUnderTheIdInLowerCase()
        => Assert.Equal("surgewave.recommend.dismissed.acme.one", PluginRecommendations.DismissKey("Acme.One"));

    private static async Task<IEnumerable<string>> ShownAsync(string[]? installed = null, string? dismissed = null)
        => Ids(await PluginRecommendations.ToShowAsync(
            s_recommended, () => Task.FromResult<IReadOnlyList<string>>(installed ?? []), key => Task.FromResult(key == dismissed)));

    private static IEnumerable<string> Ids(IEnumerable<RecommendedPlugin> plugins) => plugins.Select(p => p.Id);

    private static RecommendedPlugin Plugin(string id) => new()
    {
        Id = id,
        DisplayName = id,
        Category = "test",
        Description = "A plugin.",
        WhyRecommended = "For the test.",
    };
}
