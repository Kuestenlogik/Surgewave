using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Plugins.Tests;

public sealed class BrokerPluginDefaultsTests
{
    /// <summary>A default of true would put every community plugin behind the licence gate at once (#136).</summary>
    [Fact]
    public void APluginThatDoesNotSayNeedsNoLicence()
    {
        IBrokerPlugin plugin = new SilentPlugin();

        Assert.False(plugin.RequiresLicense);
    }

    private sealed class SilentPlugin : IBrokerPlugin
    {
        public string FeatureId => "Silent";

        public string DisplayName => "Silent";

        public bool IsConfigEnabled(IConfiguration configuration) => true;

        public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        {
        }
    }
}
