using System.Text.Json;
using System.Text.RegularExpressions;

namespace Kuestenlogik.Surgewave.Control.Tests;

/// <summary>
/// Every stylesheet, script and icon that the app's page links from the app itself is one of its static web assets.
/// A package whose assets the SDK does not pick up (Z.Blazor.Diagrams 3.0.5 under a 10.0 SDK, #361) loses them
/// without a build error, and the page gets 404 for them.
/// </summary>
public sealed partial class AppStaticAssetTests
{
    [Fact]
    public void EveryLocalLinkOfThePage_IsAStaticWebAsset()
    {
        var routes = StaticWebAssetRoutes();
        var links = LocalLinks();

        Assert.Contains(links, link => link.StartsWith("_content/Z.Blazor.Diagrams/", StringComparison.Ordinal));
        Assert.All(links, link => Assert.Contains(link, routes));
    }

    private static List<string> LocalLinks()
    {
        var page = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "App.razor.txt"));
        return
        [
            .. LinkPattern().Matches(page)
                .Select(match => match.Groups["url"].Value)
                .Where(url => url != "/" && !url.Contains("://", StringComparison.Ordinal))
                // Served by the framework's endpoint, not from the app's assets.
                .Where(url => !url.StartsWith("_framework/", StringComparison.Ordinal))
        ];
    }

    private static HashSet<string> StaticWebAssetRoutes()
    {
        var manifest = Path.Combine(AppContext.BaseDirectory, "surgewave-control.staticwebassets.endpoints.json");
        using var document = JsonDocument.Parse(File.ReadAllText(manifest));
        return
        [
            .. document.RootElement.GetProperty("Endpoints").EnumerateArray()
                .Select(endpoint => endpoint.GetProperty("Route").GetString()!)
        ];
    }

    [GeneratedRegex("(?:href|src)=\"(?<url>[^\"@]+)\"")]
    private static partial Regex LinkPattern();
}
