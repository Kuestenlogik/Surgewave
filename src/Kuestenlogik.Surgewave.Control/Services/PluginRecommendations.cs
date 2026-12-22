using Kuestenlogik.Surgewave.Plugins.Packaging.Recommendations;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Which of a page's recommended plugins the onboarding banner still shows.</summary>
public static class PluginRecommendations
{
    /// <summary>The recommendations that are neither installed nor dismissed.</summary>
    /// <param name="recommendations">What the catalog has for the page.</param>
    /// <param name="installedIds">
    /// Asks the broker for the installed plugins. A broker that cannot be asked, as on a fresh install, counts as one
    /// without any: the recommendation is shown and the operator decides.
    /// </param>
    /// <param name="isDismissed">Whether the browser holds the given <see cref="DismissKey"/>.</param>
    public static async Task<IReadOnlyList<RecommendedPlugin>> ToShowAsync(
        IReadOnlyList<RecommendedPlugin> recommendations,
        Func<Task<IReadOnlyList<string>>> installedIds,
        Func<string, Task<bool>> isDismissed)
    {
        if (recommendations.Count == 0)
            return [];

        IReadOnlyList<string> installed;
        try
        {
            installed = await installedIds();
        }
        catch (Exception)
        {
            installed = [];
        }

        var toShow = new List<RecommendedPlugin>();
        foreach (var recommendation in recommendations)
        {
            if (installed.Contains(recommendation.Id, StringComparer.OrdinalIgnoreCase))
                continue;
            if (await isDismissed(DismissKey(recommendation.Id)))
                continue;
            toShow.Add(recommendation);
        }

        return toShow;
    }

    /// <summary>The key in the browser's local storage that marks a recommendation as dismissed.</summary>
    public static string DismissKey(string pluginId)
        => $"surgewave.recommend.dismissed.{pluginId.ToLowerInvariant()}";
}
