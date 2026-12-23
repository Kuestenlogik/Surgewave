using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>The broker's settings for the fetches of a follower reach the replication, where they were read by nothing.</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ReplicaFetchSettingsTests
{
    [Fact]
    public async Task TheReplicationUsesTheBrokersFetchSettings()
    {
        var config = new BrokerConfig { ReplicaFetchWaitMaxMs = 250, ReplicaFetchMaxBytes = 4096 };
        await using var services = new ServiceCollection()
            .AddSingleton(config)
            .AddSurgewaveBroker(config)
            .BuildServiceProvider();

        var clustering = services.GetRequiredService<ClusteringConfig>();

        Assert.Equal(250, clustering.ReplicaFetchWaitMaxMs);
        Assert.Equal(4096, clustering.ReplicaFetchMaxBytes);
    }

    [Fact]
    public void WithoutSettingsBothKeepTheSameDefaults()
    {
        var (broker, clustering) = (new BrokerConfig(), new ClusteringConfig());

        Assert.Equal(broker.ReplicaFetchWaitMaxMs, clustering.ReplicaFetchWaitMaxMs);
        Assert.Equal(broker.ReplicaFetchMaxBytes, clustering.ReplicaFetchMaxBytes);
    }
}
