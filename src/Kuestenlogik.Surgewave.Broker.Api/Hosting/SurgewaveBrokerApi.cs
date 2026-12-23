using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Broker.Health;
using Kuestenlogik.Surgewave.Broker.IntentConfig;
using Kuestenlogik.Surgewave.Broker.KeyValue;
using Kuestenlogik.Surgewave.Broker.Native;
using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Broker.Queue;
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Broker.Sql;
using Kuestenlogik.Surgewave.Broker.Startup;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Reassignment;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Clustering.Upgrades;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Core.Monitoring;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Hosting;

/// <summary>
/// The gRPC and REST API of a broker (#206): what is registered for it, the gates its requests pass and its endpoints. The
/// broker application serves it, and so does a program that embeds a broker and asks for it.
/// </summary>
/// <remarks>
/// It goes on top of <see cref="SurgewaveBrokerServices.AddSurgewaveBroker"/>, in the same container, and needs a broker
/// with a cluster, which a broker on its own has as well: a cluster of one. A host calls
/// <see cref="AddSurgewaveBrokerApi"/>, <see cref="UseSurgewaveBrokerApi"/> ahead of its endpoints, and
/// <see cref="MapSurgewaveBrokerApi"/>. The Schema Registry, Connect and the installation of plugins are not part of it.
/// </remarks>
public static class SurgewaveBrokerApi
{
    /// <summary>Registers what the API needs beside the broker.</summary>
    /// <param name="services">The container of the broker.</param>
    /// <param name="configuration">The configuration with the broker's section, <c>Surgewave</c>.</param>
    public static IServiceCollection AddSurgewaveBrokerApi(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        services.AddGrpc().AddJsonTranscoding();
        services.AddGrpcReflection();
        services.AddInnerGrpcCalls();
        BrokerGrpcServices.AddTo(services);

        // Not ready before the metadata log is applied (#250); the liveness probe runs no check.
        services.AddHealthChecks().AddCheck<MetadataCaughtUpHealthCheck>("metadata");

        // JWT auth for the HTTP surface (#37), off by default. It reuses the issuer and audience of OAuth2.
        var security = configuration.GetSection($"{BrokerConfig.SectionName}:Security");
        services.AddSurgewaveRestApiAuth(
            security.GetSection("RestApiAuth").Get<RestApiAuthConfig>() ?? new RestApiAuthConfig(),
            security.GetSection("OAuth2").Get<OAuth2Config>() ?? new OAuth2Config());

        services.Configure<SqlServiceConfig>(configuration.GetSection(SqlServiceConfig.SectionName));
        services.AddSingleton<SurgewaveSqlService>();
        services.AddHostedService(sp => sp.GetRequiredService<SurgewaveSqlService>());

        services.AddSingleton<VersionCompatibilityChecker>();
        services.AddSingleton(sp => new RollingUpgradeConfig
        {
            GracefulShutdownTimeout = TimeSpan.FromSeconds(sp.GetRequiredService<BrokerConfig>().ShutdownTimeoutSeconds),
        });
        services.AddSingleton(sp => new LeadershipTransfer(
            sp.GetRequiredService<ILogger<LeadershipTransfer>>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<BrokerEngine>().Cluster!.Controller,
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<RollingUpgradeConfig>()));
        services.AddSingleton(sp => new GracefulShutdownOrchestrator(
            sp.GetRequiredService<ILogger<GracefulShutdownOrchestrator>>(),
            sp.GetRequiredService<ClusteringConfig>(),
            sp.GetRequiredService<RollingUpgradeConfig>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<LeadershipTransfer>(),
            sp.GetRequiredService<BrokerEngine>().Cluster!.MetadataLog));
        return services;
    }

    /// <summary>
    /// The gates every request passes: the token where one is asked for, the loopback rule for what grants privileges where
    /// none is, and no answer from metadata the broker has not applied yet. Ahead of the endpoints.
    /// </summary>
    public static void UseSurgewaveBrokerApi(this WebApplication app)
    {
        ArgumentNullException.ThrowIfNull(app);

        var security = app.Services.GetRequiredService<BrokerConfig>().Security;
        var logger = app.Services.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(SurgewaveBrokerApi));

        // Every WebSocket, those of the plugins too: their endpoints did not look at where a page came from.
        app.UseWebSocketsOf(security.WebSocketOrigins);
        // REST auth gate must sit ahead of the endpoint mappings (#37).
        app.UseSurgewaveRestApiAuth(security.RestApiAuth, security.OAuth2, logger);
        // Second, narrower gate for the case the one above stands down: with auth disabled (the default), writes to the
        // privilege-granting management endpoints — plugin trust store, package repositories, cluster links — are accepted
        // from loopback only. See GHSA-2fv9-qr54-gjhp.
        app.UseSurgewavePrivilegedWriteGuard(security.RestApiAuth, logger);
        // No API request is answered from metadata the broker has not applied yet (#250); health and metrics are.
        app.UseSurgewaveMetadataCatchUpGate(app.Services.GetRequiredService<ClusterController>());
    }

    /// <summary>Maps the endpoints: gRPC with its JSON transcoding, REST and the health probes.</summary>
    public static void MapSurgewaveBrokerApi(this WebApplication app)
    {
        ArgumentNullException.ThrowIfNull(app);

        var services = app.Services;
        var config = services.GetRequiredService<BrokerConfig>();
        var logManager = services.GetRequiredService<LogManager>();
        var clusterState = services.GetRequiredService<ClusterState>();

        var classic = services.GetRequiredService<ConsumerGroupCoordinator>();
        var native = services.GetRequiredService<NativeGroupCoordinator>();

        BrokerGrpcServices.MapTo(app);
        app.MapGrpcReflectionService().WithMetadata(new ActsAs(HttpMethods.Get));
        // The calls that take a stream from the client, which JSON transcoding does not carry (#352).
        app.MapGrpcOverWebSocket();

        MapHealth(app, config, clusterState);

        app.MapSurgewaveAudit(services.GetRequiredService<AuditLogger>());
        if (services.GetService<AclAuthorizer>() is { } acls)
            app.MapSurgewaveAcl(acls);
        app.MapSurgewaveQuota(services.GetRequiredService<QuotaManager>());
        // Always there: the manager itself handles whether it is on.
        app.MapSurgewaveBandwidthQuota(services.GetRequiredService<BandwidthQuotaManager>());
        app.MapMessageBrowser(logManager, services.GetRequiredService<IPayloadProducer>());
        app.MapSurgewaveQueue(services.GetRequiredService<QueueViewManager>());
        app.MapConsumerLag(services.GetRequiredService<ILagCalculator>(), services.GetRequiredService<OffsetStore>(), logManager, MembersOf);
        SqlRestApi.MapSqlRestApi(app);
        app.MapSurgewaveReassignment(
            services.GetRequiredService<ReassignmentExecutor>(),
            services.GetRequiredService<ReassignmentPlanner>(),
            services.GetRequiredService<ReassignmentConfig>());
        app.MapRollingUpgrade(
            clusterState,
            services.GetRequiredService<ClusteringConfig>(),
            services.GetRequiredService<GracefulShutdownOrchestrator>(),
            services.GetRequiredService<VersionCompatibilityChecker>());
        // Whether the configuration the broker runs on still validates, against every IValidatableConfig there is.
        app.MapConfigValidation();
        app.MapIntentConfig(new IntentConfigEngine());
        app.MapSurgewaveKv(services.GetRequiredService<KvBucketManager>());

        int MembersOf(string groupId) =>
            classic.GetGroupSummaries().FirstOrDefault(g => g.GroupId == groupId).MemberCount
            + (native.DescribeGroup(groupId)?.Members.Count ?? 0);
    }

    // The probes of Kubernetes.
    private static void MapHealth(WebApplication app, BrokerConfig config, ClusterState clusterState)
    {
        var metadataLog = app.Services.GetRequiredService<BrokerEngine>().Cluster!.MetadataLog;
        app.MapHealthChecks("/health", new HealthCheckOptions
        {
            ResponseWriter = (context, report) => context.Response.WriteAsJsonAsync(new
            {
                status = report.Status.ToString(),
                timestamp = DateTime.UtcNow,
                broker_id = config.BrokerId,
                topics_count = clusterState.Topics.Count,
                brokers_count = clusterState.Brokers.Count,
                raft_state = metadataLog.State.ToString(),
                raft_leader_id = metadataLog.LeaderId,
            }, context.RequestAborted),
        });
        // Whether the process runs: no check is run.
        app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
        app.MapHealthChecks("/health/ready");
    }
}
