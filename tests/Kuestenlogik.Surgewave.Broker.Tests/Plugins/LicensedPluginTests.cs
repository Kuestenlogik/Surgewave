using System.Net.Http.Json;
using System.Reflection;
using System.Text.Json;
using Kuestenlogik.Surgewave.Broker.Plugins;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Licensing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.Plugins;

/// <summary>
/// The licence gate (#136): whether a plugin that declares <see cref="IBrokerPlugin.RequiresLicense"/> starts, where the
/// provider that decides it comes from, and what <c>/api/license</c> says about both.
/// </summary>
public sealed class LicensedPluginTests
{
    // ── The gate ────────────────────────────────────────────────────────────

    [Fact]
    public void ALicensedPluginIsSkippedWithoutAProvider()
    {
        var (activated, services) = Activate<LicensedPlugin>(license: null);

        Assert.DoesNotContain(activated, p => p is LicensedPlugin);
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(LicensedPlugin));
    }

    [Fact]
    public void ALicensedPluginIsSkippedWhereItsFeatureIsNotEnabled()
    {
        var (activated, services) = Activate<LicensedPlugin>(new FakeLicense("Something.Else"));

        Assert.DoesNotContain(activated, p => p is LicensedPlugin);
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(LicensedPlugin));
    }

    [Fact]
    public void ALicensedPluginStartsWhereItsFeatureIsEnabledAndIsAskedForByItsFeatureId()
    {
        var license = new FakeLicense(LicensedPlugin.Feature);

        var (activated, services) = Activate<LicensedPlugin>(license);

        Assert.Contains(activated, p => p is LicensedPlugin);
        Assert.Contains(services, d => d.ServiceType == typeof(LicensedPlugin));
        Assert.Equal([LicensedPlugin.Feature], license.Asked);
    }

    [Fact]
    public void ACommunityPluginStartsWithoutAProvider()
    {
        var (activated, _) = Activate<CommunityPlugin>(license: null);

        Assert.Contains(activated, p => p is CommunityPlugin);
    }

    [Fact]
    public void ACommunityPluginIsNotAskedFor()
    {
        var license = new FakeLicense();

        var (activated, _) = Activate<CommunityPlugin>(license);

        Assert.Contains(activated, p => p is CommunityPlugin);
        Assert.Empty(license.Asked);
    }

    [Fact]
    public void ALicensedPluginThatIsNotConfiguredIsNotAskedFor()
    {
        var license = new FakeLicense(LicensedPlugin.Feature);

        var activated = BrokerPluginActivator.ActivatePlugins(new ServiceCollection(), Configuration(), license);

        Assert.DoesNotContain(activated, p => p is LicensedPlugin);
        Assert.Empty(license.Asked);
    }

    [Fact]
    public void APluginThatFailsToConfigureIsNotActivated()
    {
        var (activated, _) = Activate<FailingPlugin>(license: null);

        Assert.DoesNotContain(activated, p => p is FailingPlugin);
    }

    [Fact]
    public void TheActivatedPluginsAreRegistered()
    {
        var (activated, services) = Activate<CommunityPlugin>(license: null);

        using var provider = services.BuildServiceProvider();
        Assert.Same(activated, provider.GetRequiredService<IReadOnlyList<IBrokerPlugin>>());
    }

    // ── The provider ────────────────────────────────────────────────────────

    [Fact]
    public void WithoutAProviderTheBrokerIsTheCommunityEdition()
    {
        var services = new ServiceCollection();

        Assert.Null(LicenseProviderDiscovery.Discover([new NamedAssembly("Kuestenlogik.Surgewave.Something", typeof(CommunityPlugin))], services));
        Assert.Empty(services);
    }

    [Fact]
    public void AProviderIsFoundAndRegistered()
    {
        var services = new ServiceCollection();

        var found = LicenseProviderDiscovery.Discover([new NamedAssembly("Kuestenlogik.Surgewave.Licensing", typeof(FakeLicense))], services);

        Assert.IsType<FakeLicense>(found);
        using var provider = services.BuildServiceProvider();
        Assert.Same(found, provider.GetRequiredService<ILicenseProvider>());
    }

    [Fact]
    public void ATypeThatCannotBeCreatedDoesNotHideTheProviderBehindIt()
    {
        var assembly = new NamedAssembly(
            "Kuestenlogik.Surgewave.Licensing", typeof(LicenseWithoutDefaultConstructor), typeof(LicenseThatThrows), typeof(FakeLicense));

        Assert.IsType<FakeLicense>(LicenseProviderDiscovery.Discover([assembly], new ServiceCollection()));
    }

    /// <summary>A plugin of someone else's is loaded, but does not bring the provider that grants its own licence.</summary>
    [Theory]
    [InlineData("Acme.Licensing")]
    [InlineData("surgewave-licensing")]
    public void AProviderInAnAssemblyOfAnotherNameIsNotAsked(string assemblyName)
    {
        Assert.Null(LicenseProviderDiscovery.Discover([new NamedAssembly(assemblyName, typeof(FakeLicense))], new ServiceCollection()));
    }

    // ── /api/license ────────────────────────────────────────────────────────

    [Fact]
    public async Task TheStatusWithoutAProviderIsCommunityByName()
    {
        await using var api = await LicenseApi.StartAsync(license: null);

        var status = await api.GetAsync("/api/license/status");

        Assert.Equal("Community", status.GetProperty("edition").GetString());
        Assert.False(status.GetProperty("hasProvider").GetBoolean());
        Assert.Equal(JsonValueKind.Null, status.GetProperty("licensedTo").ValueKind);
        Assert.Equal(JsonValueKind.Null, status.GetProperty("expiresAt").ValueKind);
    }

    [Fact]
    public async Task TheStatusIsWhatTheProviderSays()
    {
        await using var api = await LicenseApi.StartAsync(new FakeLicense());

        var status = await api.GetAsync("/api/license/status");

        Assert.Equal("Enterprise", status.GetProperty("edition").GetString());
        Assert.True(status.GetProperty("hasProvider").GetBoolean());
        Assert.Equal("Acme", status.GetProperty("licensedTo").GetString());
        Assert.Equal(FakeLicense.End, status.GetProperty("expiresAt").GetDateTimeOffset());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EveryDiscoveredPluginIsListedWithItsLicenceAndWhetherItRuns(bool licensed)
    {
        // Active is told by the feature id, whatever its case.
        IBrokerPlugin[] active = [new RenamedPlugin(CommunityPlugin.Feature.ToUpperInvariant())];
        await using var api = await LicenseApi.StartAsync(licensed ? new FakeLicense(LicensedPlugin.Feature) : null, active);

        var rows = (await api.GetAsync("/api/license/plugins")).EnumerateArray().ToList();

        var community = rows.Single(r => r.GetProperty("featureId").GetString() == CommunityPlugin.Feature);
        Assert.False(community.GetProperty("requiresLicense").GetBoolean());
        Assert.True(community.GetProperty("isLicensed").GetBoolean());
        Assert.True(community.GetProperty("isActive").GetBoolean());

        var needsLicense = rows.Single(r => r.GetProperty("featureId").GetString() == LicensedPlugin.Feature);
        Assert.True(needsLicense.GetProperty("requiresLicense").GetBoolean());
        Assert.Equal(licensed, needsLicense.GetProperty("isLicensed").GetBoolean());
        Assert.False(needsLicense.GetProperty("isActive").GetBoolean());

        var names = rows.Select(r => r.GetProperty("displayName").GetString()!).ToList();
        Assert.Equal(names.Order(StringComparer.OrdinalIgnoreCase), names);
    }

    // ── Fakes ───────────────────────────────────────────────────────────────

    private const string EnabledKey = "LicensedPluginTests:Enabled";

    /// <summary>Activates with <typeparamref name="TPlugin"/> as the only one of the fakes that is configured.</summary>
    private static (IReadOnlyList<IBrokerPlugin> Activated, ServiceCollection Services) Activate<TPlugin>(ILicenseProvider? license)
        where TPlugin : IBrokerPlugin
    {
        var services = new ServiceCollection();
        return (BrokerPluginActivator.ActivatePlugins(services, Configuration((EnabledKey, typeof(TPlugin).Name)), license), services);
    }

    private static IConfiguration Configuration(params (string Key, string Value)[] values)
        => new ConfigurationBuilder()
            .AddInMemoryCollection(values.ToDictionary(v => v.Key, v => (string?)v.Value))
            .Build();

    // The activator finds every public plugin of a loaded Surgewave assembly, this one included, so the fakes stay off
    // unless a test's configuration names them.
    public abstract class FakePlugin(string featureId) : IBrokerPlugin
    {
        public string FeatureId => featureId;

        public string DisplayName => $"Fake {featureId}";

        public virtual bool RequiresLicense => false;

        public bool IsConfigEnabled(IConfiguration configuration) => configuration[EnabledKey] == GetType().Name;

        public virtual void ConfigureServices(IServiceCollection services, IConfiguration configuration)
            => services.AddSingleton(GetType(), this);
    }

    public sealed class LicensedPlugin() : FakePlugin(Feature)
    {
        public const string Feature = "LicensedPluginTests.Licensed";

        public override bool RequiresLicense => true;
    }

    public sealed class CommunityPlugin() : FakePlugin(Feature)
    {
        public const string Feature = "LicensedPluginTests.Community";
    }

    public sealed class FailingPlugin() : FakePlugin("LicensedPluginTests.Failing")
    {
        public override void ConfigureServices(IServiceCollection services, IConfiguration configuration)
            => throw new InvalidOperationException("does not start");
    }

    private sealed class RenamedPlugin(string featureId) : FakePlugin(featureId);

    // Not public: LicenseProviderDiscovery would find it for a broker that a test of this project starts.
    private sealed class FakeLicense(params string[] features) : ILicenseProvider
    {
        public static readonly DateTimeOffset End = new(2027, 3, 1, 0, 0, 0, TimeSpan.Zero);

        public FakeLicense()
            : this([])
        {
        }

        public List<string> Asked { get; } = [];

        public SurgewaveEdition Edition => SurgewaveEdition.Enterprise;

        public string? LicensedTo => "Acme";

        public DateTimeOffset? ExpiresAt => End;

        public bool IsFeatureEnabled(string featureName)
        {
            Asked.Add(featureName);
            return features.Contains(featureName);
        }
    }

    private abstract class UnusableLicense : ILicenseProvider
    {
        public SurgewaveEdition Edition => SurgewaveEdition.Community;

        public string? LicensedTo => null;

        public DateTimeOffset? ExpiresAt => null;

        public bool IsFeatureEnabled(string featureName) => false;
    }

    private sealed class LicenseWithoutDefaultConstructor : UnusableLicense
    {
        public LicenseWithoutDefaultConstructor(string file) => _ = file;
    }

    private sealed class LicenseThatThrows : UnusableLicense
    {
        public LicenseThatThrows() => throw new InvalidOperationException("no licence file");
    }

    /// <summary>An assembly of the given name that exports the given types.</summary>
    private sealed class NamedAssembly(string name, params Type[] types) : Assembly
    {
        public override AssemblyName GetName() => new(name);

        public override Type[] GetExportedTypes() => types;
    }

    private sealed class LicenseApi(WebApplication app) : IAsyncDisposable
    {
        public static async Task<LicenseApi> StartAsync(ILicenseProvider? license, params IBrokerPlugin[] activated)
        {
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseTestServer();
            builder.Logging.ClearProviders();
            var app = builder.Build();
            app.MapLicenseApi(license, activated);
            await app.StartAsync(TestContext.Current.CancellationToken);
            return new LicenseApi(app);
        }

        public async Task<JsonElement> GetAsync(string path)
        {
            using var client = app.GetTestClient();
            return await client.GetFromJsonAsync<JsonElement>(path, TestContext.Current.CancellationToken);
        }

        public ValueTask DisposeAsync() => app.DisposeAsync();
    }
}
