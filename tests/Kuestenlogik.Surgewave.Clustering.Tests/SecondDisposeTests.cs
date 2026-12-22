using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A service that runs in the background is stopped once: the second dispose of an owner that shares it does nothing,
/// where it cancelled a disposed token source (#311).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class SecondDisposeTests
{
    [Fact]
    public async Task ASecondDisposeOfARunningServiceDoesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        using var logs = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-second-dispose-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory());
        var config = new ClusteringConfig { BrokerId = 1 };
        var state = new ClusterState();
        var transport = new TcpPeerTransport();
        var link = new ClusterLink(
            new ClusterLinkConfig { LinkId = "link-1", RemoteBootstrapServers = "127.0.0.1:1" }, transport, NullLogger.Instance);
        await using var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, transport);

        var fetcher = new ReplicaFetcher(NullLogger.Instance, state, logs, replicas, config, transport);
        await fetcher.StartAsync(ct);
        var geoFetcher = new GeoReplicaFetcher(link, logs, metrics: null, NullLogger.Instance);
        geoFetcher.Start();
        var links = new ClusterLinkManager(logs, transport, metrics: null, NullLogger.Instance);
        await links.StartAsync([new ClusterLinkConfig { LinkId = "link-2", RemoteBootstrapServers = "127.0.0.1:1" }], ct);
        var sweeper = new BrokerSessionSweeper(
            new ClusterMembershipService(
                new ClusterIdManager(config, NullLogger<ClusterIdManager>.Instance), state,
                NullLogger<ClusterMembershipService>.Instance),
            TimeSpan.FromSeconds(1), NullLogger<BrokerSessionSweeper>.Instance);
        sweeper.Start();

        foreach (var service in (IAsyncDisposable[])[fetcher, geoFetcher, links, sweeper])
        {
            await service.DisposeAsync();
            Assert.Null(await Record.ExceptionAsync(async () => await service.DisposeAsync()));
        }

        await link.DisposeAsync();
    }
}
