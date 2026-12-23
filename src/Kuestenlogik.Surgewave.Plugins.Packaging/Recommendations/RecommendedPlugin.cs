using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Plugins.Packaging.Recommendations;

/// <summary>
/// A plugin that Surgewave Core recommends installing as part of a guided
/// onboarding flow (G18 "AI quickstart" — and any future curated bundles).
/// Recommendations are <b>not</b> bundled into the broker — they remain
/// regular Surgewave Plugin Packages installable via <c>surgewave plugins
/// install</c>. The catalog is just a curated hint list so operators do
/// not have to grep NuGet.
/// </summary>
public sealed class RecommendedPlugin
{
    /// <summary>The id of the plugin.</summary>
    [JsonPropertyName("id")]
    public required string Id { get; init; }

    /// <summary>The display name of the plugin.</summary>
    [JsonPropertyName("displayName")]
    public required string DisplayName { get; init; }

    /// <summary>The category the plugin is listed under.</summary>
    [JsonPropertyName("category")]
    public required string Category { get; init; }

    /// <summary>What the plugin does.</summary>
    [JsonPropertyName("description")]
    public required string Description { get; init; }

    /// <summary>What the user gains from it.</summary>
    [JsonPropertyName("whyRecommended")]
    public required string WhyRecommended { get; init; }

    /// <summary>The website of the plugin.</summary>
    [JsonPropertyName("projectUrl")]
    public string? ProjectUrl { get; init; }

    /// <summary>The source the plugin can be installed from.</summary>
    [JsonPropertyName("source")]
    public string? Source { get; init; }

    /// <summary>The pages of the Control UI on which the plugin is recommended.</summary>
    [JsonPropertyName("relevantPages")]
    public string[] RelevantPages { get; init; } = [];
}
