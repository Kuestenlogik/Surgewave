using System.Reflection;
using System.Text.Json;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Licensing;
using Kuestenlogik.Surgewave.Plugins.Packaging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Plugins;

/// <summary>
/// Discovers and activates <see cref="IBrokerPlugin"/> and <see cref="IProtocolPlugin"/>
/// implementations at broker startup via assembly scanning.
/// </summary>
public static class BrokerPluginActivator
{
    // Names of assemblies loaded from the plugins/ directory. Populated by
    // EnsurePluginsLoaded() and used by Discover<T>() so that third-party
    // assemblies with non-Kuestenlogik namespaces are also scanned, without relying on
    // Assembly.Location (which is empty for bundled single-file assemblies).
    private static readonly HashSet<string> _pluginAssemblyNames =
        new(StringComparer.OrdinalIgnoreCase);

    private static readonly JsonSerializerOptions _jsonOptions = new() { PropertyNameCaseInsensitive = true };

    // Directories to load plugins from, set once by the host before the first
    // Discover<T>(). Null means "not configured", which falls back to the default
    // search order. Discover<T>() takes no arguments and is called from several
    // places, so the alternative was threading configuration through all of them.
    private static IReadOnlyList<string>? _pluginDirectories;
    private static ILogger? _loadLogger;

    /// <summary>
    /// Tells the activator where to look for plugins, and where to report what it
    /// found. Call once during host startup, before any <see cref="Discover{T}"/>.
    /// </summary>
    /// <remarks>
    /// This exists because loading used to read <c>plugins/</c> next to the
    /// executable and nothing else — <c>Surgewave:PluginsDirectory</c> was honoured
    /// when layering in plugin default settings and when building the signer, but
    /// not when actually loading the assemblies. Pointing that setting at a
    /// directory therefore changed a plugin's configuration without changing which
    /// plugins existed.
    /// </remarks>
    public static void ConfigureDirectories(IReadOnlyList<string> directories, ILogger? logger = null)
    {
        _pluginDirectories = directories;
        _loadLogger = logger;
    }

    /// <summary>
    /// Scans all loaded assemblies for <see cref="IBrokerPlugin"/> implementations,
    /// checks configuration and licensing, and calls ConfigureServices on each enabled plugin.
    /// Plugins signal whether they need a licence via <see cref="IBrokerPlugin.RequiresLicense"/>;
    /// when set, the broker consults <see cref="ILicenseProvider.IsFeatureEnabled"/> with
    /// the plugin's <see cref="IPlugin.FeatureId"/> before activation. Community plugins
    /// (RequiresLicense=false) load unconditionally.
    /// </summary>
    public static IReadOnlyList<IBrokerPlugin> ActivatePlugins(
        IServiceCollection services,
        IConfiguration configuration,
        ILicenseProvider? license = null,
        ILogger? logger = null)
    {
        var discoverySw = System.Diagnostics.Stopwatch.StartNew();
        var discovered = Discover<IBrokerPlugin>();
        discoverySw.Stop();

        logger?.LogInformation("Discovered {Count} broker plugin(s) in {ElapsedMs}ms: {Plugins}",
            discovered.Count, discoverySw.ElapsedMilliseconds,
            string.Join(", ", discovered.Select(p => p.DisplayName)));

        return ActivatePlugins(services, configuration, discovered, license, logger);
    }

    /// <summary>The same for the plugins a host has discovered itself, with <see cref="DiscoverIn{T}"/>.</summary>
    public static IReadOnlyList<IBrokerPlugin> ActivatePlugins(
        IServiceCollection services,
        IConfiguration configuration,
        IReadOnlyList<IBrokerPlugin> discovered,
        ILicenseProvider? license,
        ILogger? logger)
    {
        var activated = new List<IBrokerPlugin>();

        foreach (var plugin in discovered)
        {
            if (!plugin.IsConfigEnabled(configuration))
            {
                logger?.LogDebug("Broker plugin '{Plugin}' is not enabled in configuration", plugin.DisplayName);
                continue;
            }

            // License gate: plugin self-declares via RequiresLicense whether it needs a
            // licence. The core makes no assumption about which feature ids are licensed
            // — each plugin owns that decision in its own repository.
            if (plugin.RequiresLicense)
            {
                if (license is null || !license.IsFeatureEnabled(plugin.FeatureId))
                {
                    logger?.LogWarning(
                        "Broker plugin '{Plugin}' requires a licence for feature '{Feature}' — skipped (no licence provider or feature not enabled)",
                        plugin.DisplayName, plugin.FeatureId);
                    continue;
                }
            }

            try
            {
                plugin.ConfigureServices(services, configuration);
                activated.Add(plugin);
                logger?.LogInformation("Activated broker plugin: {Plugin} (feature: {Feature})",
                    plugin.DisplayName, plugin.FeatureId);
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Failed to activate broker plugin '{Plugin}'", plugin.DisplayName);
            }
        }

        services.AddSingleton<IReadOnlyList<IBrokerPlugin>>(activated);
        return activated;
    }

    /// <summary>
    /// Calls <see cref="IBrokerPlugin.ConfigureAsync"/> on all activated broker plugins
    /// after app.Build(). Plugins map their own endpoints, configure middleware, and
    /// perform async initialization (connect clients, start background services, etc.).
    /// </summary>
    public static async Task ConfigureBrokerPluginsAsync(object host, IServiceProvider services, IReadOnlyList<IBrokerPlugin> activated)
    {
        var logger = services.GetService<ILoggerFactory>()?.CreateLogger(typeof(BrokerPluginActivator));
        var totalSw = System.Diagnostics.Stopwatch.StartNew();

        foreach (var plugin in activated)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            await plugin.ConfigureAsync(host, services);
            sw.Stop();
            logger?.LogInformation("Plugin Configure: {Plugin} completed in {ElapsedMs}ms",
                plugin.DisplayName, sw.ElapsedMilliseconds);
        }

        totalSw.Stop();
        logger?.LogInformation("All {Count} broker plugin(s) configured in {TotalMs}ms",
            activated.Count, totalSw.ElapsedMilliseconds);
    }

    /// <summary>
    /// Disposes all activated broker plugins during graceful shutdown.
    /// Plugins that acquired resources (network connections, background services, etc.)
    /// in <see cref="IBrokerPlugin.ConfigureAsync"/> should release them in
    /// <see cref="IAsyncDisposable.DisposeAsync"/>.
    /// </summary>
    public static async Task DisposeBrokerPluginsAsync(IReadOnlyList<IBrokerPlugin> activated, ILogger? logger = null)
    {
        foreach (var plugin in activated)
        {
            // Plugins that need cleanup implement IAsyncDisposable on their own class.
            // No interface constraint required — opt-in pattern.
            if (plugin is IAsyncDisposable disposable)
            {
                try
                {
                    await disposable.DisposeAsync();
                    logger?.LogDebug("Disposed plugin: {Plugin}", plugin.DisplayName);
                }
                catch (Exception ex)
                {
                    logger?.LogError(ex, "Error disposing plugin '{Plugin}'", plugin.DisplayName);
                }
            }
        }
    }

    /// <summary>
    /// Scans all loaded assemblies for <see cref="IProtocolPlugin"/> implementations,
    /// checks configuration, and calls ConfigureServices on each enabled protocol.
    /// Protocol plugins are not license-gated (community features).
    /// </summary>
    public static IReadOnlyList<IProtocolPlugin> ActivateProtocols(
        IServiceCollection services,
        IConfiguration configuration,
        ILogger? logger = null)
    {
        var discovered = Discover<IProtocolPlugin>();

        logger?.LogInformation("Discovered {Count} protocol plugin(s): {Plugins}",
            discovered.Count, string.Join(", ", discovered.Select(p => p.DisplayName)));

        return ActivateProtocols(services, configuration, discovered, logger);
    }

    /// <summary>The same for the plugins a host has discovered itself, with <see cref="DiscoverIn{T}"/>.</summary>
    public static IReadOnlyList<IProtocolPlugin> ActivateProtocols(
        IServiceCollection services,
        IConfiguration configuration,
        IReadOnlyList<IProtocolPlugin> discovered,
        ILogger? logger)
    {
        var activated = new List<IProtocolPlugin>();

        foreach (var plugin in discovered)
        {
            if (!plugin.IsConfigEnabled(configuration))
            {
                logger?.LogDebug("Protocol plugin '{Plugin}' is not enabled in configuration", plugin.DisplayName);
                continue;
            }

            try
            {
                plugin.ConfigureServices(services, configuration);
                activated.Add(plugin);
                logger?.LogInformation("Activated protocol plugin: {Plugin} (port: {Port})",
                    plugin.DisplayName, plugin.DefaultPort > 0 ? plugin.DefaultPort : "shared");
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Failed to activate protocol plugin '{Plugin}'", plugin.DisplayName);
            }
        }

        services.AddSingleton<IReadOnlyList<IProtocolPlugin>>(activated);
        return activated;
    }

    /// <summary>
    /// Calls <see cref="IProtocolPlugin.Configure"/> on all activated protocol plugins after app.Build(),
    /// so each plugin maps its endpoints and middleware on the host.
    /// </summary>
    public static void ConfigureProtocols(object host, IServiceProvider services, IReadOnlyList<IProtocolPlugin> activated)
    {
        foreach (var plugin in activated)
        {
            plugin.Configure(host, services);
        }
    }

    /// <summary>
    /// Discovers all concrete implementations of T in loaded Kuestenlogik.Surgewave assemblies
    /// and any assemblies loaded from the plugins/ directory.
    /// </summary>
    public static List<T> Discover<T>() where T : class, IPlugin
    {
        EnsurePluginsLoaded();

        // Filter to Surgewave assemblies (Kuestenlogik.Surgewave.* host libs + surgewave-*
        // executables + any loaded from plugins/) then delegate the actual type scanning +
        // instantiation to the shared helper. The executable-prefix branch matters for
        // built-in plugins that live inside surgewave-broker.dll itself (Connect / AutoTuning /
        // Schema-Registry); without it Discover<IBrokerPlugin>() would return zero results.
        var surgewaveAssemblies = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a =>
            {
                var name = a.GetName().Name;
                if (name is null) return false;
                return SurgewavePackageConventions.IsSurgewaveHostAssembly(name)
                    || _pluginAssemblyNames.Contains(name);
            });

        return PluginAssemblyScanner.FindImplementations<T>(surgewaveAssemblies).ToList();
    }

    /// <summary>
    /// The implementations of T that the plugins installed in <paramref name="directory"/> bring, and no others: an embedded
    /// broker shares its process with whatever else its host has loaded, and a process may hold several with plugins of
    /// their own (#206).
    /// </summary>
    public static IReadOnlyList<T> DiscoverIn<T>(string directory, ILogger? logger = null) where T : class, IPlugin
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);

        var plugins = SelectPlugins([directory], logger);
        LoadAssemblies(plugins, LoadedAssemblyNames());

        var loaded = AppDomain.CurrentDomain.GetAssemblies().ToLookup(a => a.GetName().Name, StringComparer.OrdinalIgnoreCase);
        var assemblies = new List<Assembly>();
        foreach (var (pluginDir, manifest) in plugins)
        {
            foreach (var file in manifest.Assemblies)
            {
                if (loaded[Path.GetFileNameWithoutExtension(file)].FirstOrDefault() is { } assembly)
                    assemblies.Add(assembly);
                else
                    logger?.LogWarning("Plugin {PluginId} in {Directory}: its assembly {Assembly} could not be loaded", manifest.Id, pluginDir, file);
            }
        }

        return PluginAssemblyScanner.FindImplementations<T>(assemblies.Distinct()).ToList();
    }

    /// <summary>
    /// Loads Surgewave assemblies from the application directory (dev mode) and
    /// manifest-declared assemblies from each &lt;scope&gt;/&lt;id&gt;/ subdirectory of the
    /// configured plugin directories. Already-loaded assemblies are skipped.
    /// </summary>
    private static void EnsurePluginsLoaded()
    {
        var loadedNames = LoadedAssemblyNames();

        // Dev mode: load Kuestenlogik.Surgewave.* assemblies that live alongside the exe.
        // In single-file publish this directory has no managed DLLs — the loop is a no-op.
        // SurgewavePackageConventions.HostAssemblyPrefix is the single authoritative definition
        // of the Surgewave assembly naming convention used throughout broker and packager.
        var baseDir = AppContext.BaseDirectory;
        foreach (var dll in Directory.GetFiles(baseDir, $"{SurgewavePackageConventions.HostAssemblyPrefix}*.dll"))
            TryLoadAssembly(dll, isPluginAssembly: false, loadedNames);

        LoadAssemblies(SelectPlugins(_pluginDirectories ?? SurgewavePluginDirectories.SearchOrder(), _loadLogger), loadedNames);
    }

    private static HashSet<string> LoadedAssemblyNames() => new(
        AppDomain.CurrentDomain.GetAssemblies()
            .Select(a => a.GetName().Name)
            .Where(n => n != null)!,
        StringComparer.OrdinalIgnoreCase);

    // Each installed plugin lives in <scope>/<id>/ and declares its assemblies in a
    // plugin.json manifest. Loading is driven by the manifest, so no naming convention
    // filter is needed here.
    //
    // Resolve by plugin id across all scopes BEFORE loading anything. Doing it
    // the other way round would make precedence an accident of iteration order:
    // TryLoadAssembly skips assemblies that are already loaded, so whichever
    // scope happened to be visited first would silently win, and the scope that
    // lost would leave no trace anywhere.
    private static List<(string Directory, PluginManifest Manifest)> SelectPlugins(IReadOnlyList<string> directories, ILogger? logger)
    {
        var selected = new Dictionary<string, (string Directory, PluginManifest Manifest)>(StringComparer.OrdinalIgnoreCase);

        foreach (var scopeDir in directories)
        {
            if (!Directory.Exists(scopeDir)) continue;

            foreach (var manifestFile in Directory.GetFiles(scopeDir, SurgewavePackageConventions.ManifestFileName, SearchOption.AllDirectories))
            {
                var pluginDir = Path.GetDirectoryName(manifestFile)!;
                var manifest = TryReadManifest(manifestFile);
                if (manifest == null) continue;

                if (selected.TryGetValue(manifest.Id, out var previous) && previous.Directory != pluginDir)
                {
                    logger?.LogInformation(
                        "Plugin {PluginId} in {Directory} takes precedence over the copy in {ShadowedDirectory}",
                        manifest.Id, pluginDir, previous.Directory);
                }

                selected[manifest.Id] = (pluginDir, manifest);
            }
        }

        return [.. selected.Values];
    }

    private static void LoadAssemblies(List<(string Directory, PluginManifest Manifest)> plugins, HashSet<string> loadedNames)
    {
        foreach (var (pluginDir, manifest) in plugins)
        {
            PluginNativeLibraries.Register(pluginDir);

            // Load the plugin's own assemblies — these are scanned for IPlugin implementations
            foreach (var assemblyFile in manifest.Assemblies)
                TryLoadAssembly(Path.Combine(pluginDir, assemblyFile), isPluginAssembly: true, loadedNames);

            // Load exclusive third-party deps from deps/ — needed for resolution, not scanned
            var depsDir = Path.Combine(pluginDir, "deps");
            if (Directory.Exists(depsDir))
                foreach (var dep in Directory.GetFiles(depsDir, "*.dll"))
                    TryLoadAssembly(dep, isPluginAssembly: false, loadedNames);
        }
    }

    private static void TryLoadAssembly(string path, bool isPluginAssembly, HashSet<string> loadedNames)
    {
        try
        {
            if (!File.Exists(path)) return;
            var asmName = AssemblyName.GetAssemblyName(path).Name;
            if (asmName == null || loadedNames.Contains(asmName)) return;

            Assembly.LoadFrom(path);
            loadedNames.Add(asmName);

            // Track plugin assemblies so Discover<T>() includes them even when their
            // namespace doesn't start with Kuestenlogik.Surgewave. (third-party protocols).
            if (isPluginAssembly)
                _pluginAssemblyNames.Add(asmName);
        }
        catch
        {
            // Ignore DLLs that cannot be loaded (native, corrupt, incompatible platform, etc.)
        }
    }

    private static PluginManifest? TryReadManifest(string path)
    {
        try
        {
            var json = File.ReadAllText(path);
            return JsonSerializer.Deserialize<PluginManifest>(json, _jsonOptions);
        }
        catch
        {
            return null;
        }
    }
}
