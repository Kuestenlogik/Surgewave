using System.Reflection;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Licensing;
using Kuestenlogik.Surgewave.Plugins.Packaging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Plugins;

/// <summary>
/// Discovers and initializes an <see cref="ILicenseProvider"/> before plugin activation.
/// If Surgewave.Licensing is present as an assembly, its provider is instantiated and registered.
/// If not, the broker runs in Community Edition mode (no enterprise features).
/// </summary>
public static class LicenseProviderDiscovery
{
    /// <summary>
    /// Scans loaded assemblies for an <see cref="ILicenseProvider"/> implementation,
    /// initializes it, and registers it in DI.
    /// Returns the provider (or null for Community Edition).
    /// </summary>
    public static ILicenseProvider? Discover(
        IServiceCollection services,
        IConfiguration configuration,
        ILogger? logger = null)
        => Discover(AppDomain.CurrentDomain.GetAssemblies(), services, logger);

    /// <remarks>
    /// Only assemblies named <c>Kuestenlogik.Surgewave.*</c> are asked. A plugin of another name is loaded and may
    /// declare that it needs a licence, but not bring the provider that grants it.
    /// </remarks>
    internal static ILicenseProvider? Discover(
        IEnumerable<Assembly> assemblies,
        IServiceCollection services,
        ILogger? logger = null)
    {
        var candidates = assemblies.Where(a =>
            a.GetName().Name?.StartsWith(SurgewavePackageConventions.HostAssemblyPrefix, StringComparison.OrdinalIgnoreCase) == true);

        // One type that cannot be created does not hide the others of its assembly.
        var provider = PluginAssemblyScanner.FindImplementations<ILicenseProvider>(candidates).FirstOrDefault();
        if (provider is null)
        {
            logger?.LogInformation("No license provider found — running as Community Edition");
            return null;
        }

        services.AddSingleton(provider);

        logger?.LogInformation(
            "License provider loaded: {Type} — Edition: {Edition}, Licensed to: {LicensedTo}",
            provider.GetType().Name, provider.Edition, provider.LicensedTo ?? "Community");

        return provider;
    }
}
