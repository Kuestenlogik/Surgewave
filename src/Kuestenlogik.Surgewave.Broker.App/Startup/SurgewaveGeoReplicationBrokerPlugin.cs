using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Startup;

/// <summary>
/// <see cref="IBrokerPlugin"/> that activates built-in geo-replication via
/// <see cref="ClusterLinkManager"/>. Opt-in via <c>Surgewave:GeoReplicationEnabled=true</c>.
/// Statically configured <c>Surgewave:ClusterLinks</c> entries are connected at startup;
/// additional links can be created at runtime through the management REST API
/// (<c>/api/cluster-links</c>, see <see cref="ClusterLinkRestApi"/>), so an empty
/// link list is valid.
/// </summary>
public sealed class SurgewaveGeoReplicationBrokerPlugin : IBrokerPlugin
{
    /// <inheritdoc />
    public string FeatureId => "Surgewave.GeoReplication";

    /// <inheritdoc />
    public string DisplayName => "Geo-Replication";

    /// <inheritdoc />
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>("Surgewave:GeoReplicationEnabled", false);

    /// <inheritdoc />
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        // Of the container, which stops it with the broker and before the logs it writes to.
        => services.AddSingleton(sp =>
        {
            var config = sp.GetRequiredService<BrokerConfig>();
            var cluster = sp.GetService<BrokerCluster>();
            return new ClusterLinkManager(
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<IPeerTransport>(),
                sp.GetRequiredService<BrokerMetrics>(),
                sp.GetRequiredService<ILogger<ClusterLinkManager>>(),
                new ClusterLinkBroker
                {
                    IsController = () => cluster?.View.IsController != false,
                    Leadership = sp.GetService<IPartitionLeadership>(),
                    Partitions = cluster?.View,
                    Groups = sp.GetService<IConsumerGroupCoordinator>(),
                    Coordinators = sp.GetService<ICoordinatorLocator>(),
                    Acls = sp.GetService<IAuthorizer>() is { } authorizer ? new ClusterLinkAcls(authorizer) : null,
                    ReplicationFactor = () => cluster is null ? (short)1 : config.DefaultReplicationFactor,
                });
        });

    /// <inheritdoc />
    public async Task ConfigureAsync(object host, IServiceProvider services)
    {
        var app = (WebApplication)host;
        var config = services.GetRequiredService<BrokerConfig>();
        var logger = services.GetRequiredService<ILogger<Program>>();
        var links = services.GetRequiredService<ClusterLinkManager>();

        // No link needs to be configured: others are made at runtime over the REST API.
        await links.StartAsync(config.ClusterLinks ?? [], CancellationToken.None);
        logger.LogInformation("Geo-replication started with {LinkCount} configured cluster links", config.ClusterLinks?.Length ?? 0);

        app.MapSurgewaveClusterLinks(links);
        logger.LogInformation("  - Cluster Links API:   {Host}:{GrpcPort}/api/cluster-links", config.Host, config.GrpcPort);
    }
}

/// <summary>Writes the access rules of a remote cluster into this broker's own (#7).</summary>
internal sealed class ClusterLinkAcls(IAuthorizer authorizer) : IClusterLinkAcls
{
    public bool Add(RemoteAcl acl)
    {
        var entry = EntryOf(acl);
        if (authorizer.ListAcls(e => e == entry).Any())
            return false;
        authorizer.AddAcl(entry);
        authorizer.SaveToFile();
        return true;
    }

    public void Remove(RemoteAcl acl)
    {
        var entry = EntryOf(acl);
        if (authorizer.RemoveAcls(e => e == entry) > 0)
            authorizer.SaveToFile();
    }

    // The broker's own numbers are those of Kafka's protocol.
    private static AclEntry EntryOf(RemoteAcl acl) => new()
    {
        Principal = acl.Principal,
        Host = acl.Host,
        ResourceType = (AclResourceType)acl.ResourceType,
        ResourceName = acl.ResourceName,
        PatternType = (AclPatternType)acl.PatternType,
        Operation = (AclOperation)acl.Operation,
        Permission = (AclPermission)acl.Permission,
    };
}
