using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Plugins.Packaging;

/// <summary>
/// Manifest for a Surgewave plugin package (.swpkg).
/// </summary>
[SuppressMessage("Design", "CA1056:URI-like properties should not be strings",
    Justification = "JSON serialization requires string type for URLs")]
// A record rather than a class so a caller can override a single field with
// `with` — the build needs to stamp the version without restating twenty
// properties. Serialization is unaffected: init accessors and JsonPropertyName
// behave identically.
public sealed record PluginManifest
{
    /// <summary>The id of the plugin, unique across all plugins.</summary>
    [JsonPropertyName("id")]
    public required string Id { get; init; }

    /// <summary>The display name of the plugin.</summary>
    [JsonPropertyName("name")]
    public required string Name { get; init; }

    /// <summary>The version of the plugin.</summary>
    [JsonPropertyName("version")]
    public required string Version { get; init; }

    /// <summary>What the plugin is for.</summary>
    [JsonPropertyName("description")]
    public string? Description { get; init; }

    /// <summary>Who wrote the plugin.</summary>
    [JsonPropertyName("authors")]
    public string[]? Authors { get; init; }

    /// <summary>The license of the plugin, as an SPDX expression.</summary>
    [JsonPropertyName("license")]
    public string? License { get; init; }

    /// <summary>The website of the plugin.</summary>
    [JsonPropertyName("projectUrl")]
    public string? ProjectUrl { get; init; }

    /// <summary>Words the plugin is found by.</summary>
    [JsonPropertyName("tags")]
    public string[]? Tags { get; init; }

    /// <summary>
    /// Path to an icon file inside the .swpkg package (e.g., "icon.png").
    /// Supported formats: PNG, SVG. Recommended size: 128x128 or 256x256.
    /// Displayed in Surgewave Control Plugin UI and Marketplace.
    /// </summary>
    [JsonPropertyName("icon")]
    public string? Icon { get; init; }

    /// <summary>The oldest version of Surgewave the plugin runs on.</summary>
    [JsonPropertyName("minRuntimeVersion")]
    public string? MinRuntimeVersion { get; init; }

    /// <summary>The NuGet packages the plugin needs, by id, with their versions.</summary>
    [JsonPropertyName("dependencies")]
    public Dictionary<string, string>? Dependencies { get; init; }

    /// <summary>The other plugins this one needs.</summary>
    [JsonPropertyName("surgewaveDependencies")]
    public PluginDependency[]? SurgewaveDependencies { get; init; }

    /// <summary>The SHA-256 hash of the package content.</summary>
    [JsonPropertyName("sha256")]
    public string? Sha256 { get; init; }

    /// <summary>
    /// Plugin assemblies to scan for IPlugin implementations.
    /// Other DLLs in lib/ are loaded as dependencies but not scanned.
    /// </summary>
    [JsonPropertyName("assemblies")]
    public required string[] Assemblies { get; init; }

    /// <summary>
    /// Path to the plugin's default settings file inside the .swpkg package
    /// (typically <c>"pluginsettings.json"</c>). When the plugin is installed,
    /// this file is extracted next to the plugin's DLLs and the broker layers
    /// it into its <c>Microsoft.Extensions.Configuration.IConfiguration</c>
    /// at a lower priority than the broker's own <c>appsettings.json</c> — so
    /// plugin authors can ship recommended defaults that user overrides still
    /// take precedence over.
    ///
    /// <para>
    /// The file should contain just the plugin's own configuration sections
    /// (e.g. a top-level <c>"Surgewave:Mqtt"</c> object) — not a full broker
    /// appsettings document. Schema: standard JSON, no comments, no trailing
    /// commas (it is read by the same JSON provider as the broker's appsettings).
    /// </para>
    /// </summary>
    [JsonPropertyName("pluginSettings")]
    public string? PluginSettings { get; init; }

    /// <summary>The JSON schema the manifest follows, for editors.</summary>
    [JsonPropertyName("$schema")]
    public string? Schema { get; init; }
}
