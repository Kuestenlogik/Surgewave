using System.Net.Http;
using System.Security.Cryptography;
using Kuestenlogik.Surgewave.Broker.ShareGroups;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.AutoTuning;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.Quotas;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Read;
using Kuestenlogik.Surgewave.Storage.Disaggregated.Routing;
using Kuestenlogik.Surgewave.Broker.Security.OAuthBearer;
using Kuestenlogik.Surgewave.Broker.Telemetry;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Coordination.ShareGroups;
using Kuestenlogik.Surgewave.Coordination.Streams;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Observability;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Protocol plugin advertising the Kafka wire protocol — native-first Surgewave's optional
/// compatibility layer (#58 / #41). Kafka rides the broker's shared TCP listener (auto-detected
/// by the first magic bytes), so this plugin opens no port of its own.
/// <para>
/// #59 b5 ATOMIC FLIP: the entire Kafka wire stack now lives here. <see cref="ConfigureServices"/>
/// registers the request handlers, the SASL/SCRAM/OAUTHBEARER stack, the inter-broker
/// ControllerClient/BrokerLifecycle/TxnMarker wire codecs, and the <see cref="KafkaConnectionHandler"/>
/// that owns the connection loop — all resolving the broker's protocol-neutral service seams
/// (IBrokerConfigView / IQuotaManager / IAuthorizer / IBrokerMetrics / the coordinator interfaces /
/// the clustering types). The broker host no longer carries any Kafka-named type.
/// </para>
/// </summary>
public sealed class SurgewaveKafkaProtocolPlugin : IProtocolPlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Protocol.Kafka";

    /// <inheritdoc/>
    public string DisplayName => "Kafka Protocol";

    /// <summary>0 — Kafka shares the broker's main listener; there is no separate Kafka port.</summary>
    public int DefaultPort => 0;

    /// <summary>
    /// Enabled by default (unlike opt-in protocols): Kafka compatibility is on unless the operator
    /// sets <c>Surgewave:Kafka:Enabled=false</c> to run native-only.
    /// </summary>
    public bool IsConfigEnabled(IConfiguration configuration)
        => configuration.GetValue<bool>("Surgewave:Kafka:Enabled", true);

    /// <inheritdoc/>
    public void ConfigureServices(IServiceCollection services, IConfiguration configuration)
        => AddKafkaProtocol(services, configuration, clustered: true);

    /// <summary>
    /// Registers the Kafka protocol for a broker composed by the host's services: what the plugin does in the broker
    /// application, and what a program that embeds a broker calls itself (#206).
    /// </summary>
    /// <param name="services">The host's services.</param>
    /// <param name="configuration">The configuration, with the broker's settings in the section <c>Surgewave</c>.</param>
    /// <param name="clustered">
    /// Whether the broker is in a cluster. Without one it leads every partition and coordinates every group itself, and
    /// the requests brokers send each other have no handler.
    /// </param>
    public static void AddKafkaProtocol(IServiceCollection services, IConfiguration configuration, bool clustered)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        // The broker's static config type (BrokerConfig) is not visible here; surface the neutral
        // scalars the handlers need from IConfiguration / IBrokerConfigView instead.
        // Default MUST match BrokerConfig.KafkaPipelineDepth (8) — same key, same fallback — so
        // relocating the wire loop into this plugin (#59 b5) does not silently change the pipeline
        // depth when the operator leaves the key unset.
        var pipelineDepth = configuration.GetValue<int>("Surgewave:KafkaPipelineDepth", 8);

        // The Telemetry handler wants ClientTelemetryConfig (Broker.Abstractions); expose it as a
        // DI service resolved off the neutral config view is not possible (not on the view), so bind
        // it from configuration directly.
        services.AddSingleton(sp =>
            configuration.GetSection("Surgewave:Telemetry").Get<ClientTelemetryConfig>() ?? new ClientTelemetryConfig());

        // ── SASL / SCRAM / OAUTHBEARER stack ─────────────────────────────────────
        RegisterSasl(services, configuration);

        // ── Request handlers (IKafkaRequestHandler) ──────────────────────────────
        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var dataApiHandler = new DataApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<IProduceTransactionCoordinator>(),
                sp.GetRequiredService<IQuotaManager>(),
                sp.GetRequiredService<RecordBatchSerializer>(),
                sp.GetService<IAuthorizer>(),
                sp.GetService<IDeduplicationManager>(),
                sp.GetService<IDelayIndex>(),
                sp.GetService<ITtlIndex>(),
                sp.GetService<IBrokerMetrics>(),
                sp.GetRequiredService<ILogger<DataApiHandler>>(),
                sp.GetService<IBandwidthQuota>(),
                sp.GetService<SurgewaveBrokerObservability>(),
                coldStartProfiler: sp.GetService<IColdStartProfiler>(),
                partitionAppender: sp.GetService<IPartitionAppender>(),
                disaggregatedReader: sp.GetService<IDisaggregatedSegmentReader>());

            // Resolved through the neutral Core contract, so this stays a Kafka plugin with no edge
            // to Clustering; the host registers whichever implementation it has (#122).
            dataApiHandler.SetCommitGate(sp.GetService<IPartitionCommitGate>());
            // Who leads a partition, when the host knows (#164, #227): a produce for one another broker leads is
            // answered NOT_LEADER_OR_FOLLOWER instead of being appended to a follower's copy.
            dataApiHandler.SetPartitionLeadership(sp.GetService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>());
            return dataApiHandler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var metadataApiHandler = new MetadataApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<ILogger<MetadataApiHandler>>());
            if (clustered)
            {
                metadataApiHandler.SetClusterState(sp.GetRequiredService<ClusterState>());
                metadataApiHandler.SetCoordinatorLocator(sp.GetRequiredService<ICoordinatorLocator>());
                metadataApiHandler.SetBrokerFencing(sp.GetRequiredService<ClusterMembershipService>().IsKnownFenced);
            }

            return metadataApiHandler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var topicAdminHandler = new TopicAdminHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<IQuotaManager>(),
                sp.GetService<IAuditLogger>(),
                sp.GetRequiredService<ILogger<TopicAdminHandler>>());
            // CreateTopics goes through the controller into the metadata log, the only store of topics (#163), as
            // every creation does once the cluster controller routes the log manager's (#214); resolving the
            // controller here makes sure it does before the first request.
            _ = sp.GetService<ClusterController>();
            return topicAdminHandler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var configApiHandler = new ConfigApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetRequiredService<IDynamicBrokerConfig>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetService<IShareGroupConfigStore>());
            if (clustered)
                configApiHandler.SetClusterState(sp.GetRequiredService<ClusterState>());
            return configApiHandler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var scram = sp.GetRequiredService<ScramStores>();
            return new SecurityApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetService<SaslAuthenticator>(),
                sp.GetService<IAuthorizer>(),
                sp.GetService<IAuditLogger>(),
                sp.GetRequiredService<ILogger<SecurityApiHandler>>(),
                scramSha256Store: scram.Sha256,
                scramSha512Store: scram.Sha512,
                scramFile: scram.File);
        });

        if (clustered)
        {
            services.AddSingleton<IKafkaRequestHandler>(sp => new InterBrokerApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<ReplicaManager>(),
                sp.GetRequiredService<LogManager>(),
                sp.GetRequiredService<ILogger<InterBrokerApiHandler>>(),
                sp.GetService<ITransactionMarkerSink>(),
                isrUpdateApplier: sp.GetRequiredService<ClusterController>()));
        }

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var handler = new ConsumerGroupApiHandler(
                sp.GetRequiredService<IConsumerGroupCoordinator>(),
                sp.GetRequiredService<IConsumerGroupV2Coordinator>(),
                sp.GetRequiredService<ILogger<ConsumerGroupApiHandler>>(),
                sp.GetRequiredService<IStreamsGroupCoordinator>());
            if (clustered)
                handler.SetCoordinatorLocator(sp.GetRequiredService<ICoordinatorLocator>());
            return handler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var handler = new ShareGroupApiHandler(
                sp.GetRequiredService<IShareGroupCoordinator>(), sp.GetRequiredService<ILogger<ShareGroupApiHandler>>());
            handler.SetPartitionLeadership(sp.GetService<Kuestenlogik.Surgewave.Broker.Abstractions.Routing.IPartitionLeadership>());
            return handler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp => new TransactionApiHandler(
            sp.GetRequiredService<ITransactionCoordinator>(),
            sp.GetRequiredService<ILogger<TransactionApiHandler>>()));

        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var handler = new ConsumerGroupV2ApiHandler(
                sp.GetRequiredService<IConsumerGroupV2Coordinator>(),
                sp.GetRequiredService<LogManager>().ResolveTopicId,
                sp.GetRequiredService<ILogger<ConsumerGroupV2ApiHandler>>());
            if (clustered)
                handler.SetCoordinatorLocator(sp.GetRequiredService<ICoordinatorLocator>());
            return handler;
        });

        services.AddSingleton<IKafkaRequestHandler>(sp => new StreamsGroupApiHandler(
            sp.GetRequiredService<IStreamsGroupCoordinator>(),
            sp.GetRequiredService<ILogger<StreamsGroupApiHandler>>()));

        // Without a cluster nothing is being reassigned (#240), and the broker is the leader of every partition and the
        // only one for a replica (#249): both are answers, so the handler is there all the same.
        services.AddSingleton<IKafkaRequestHandler>(sp => new ClusterAdminHandler(
            sp.GetService<ClusterController>(),
            sp.GetService<PartitionReassignmentManager>(),
            sp.GetRequiredService<ClusterState>(),
            sp.GetRequiredService<ILogger<ClusterAdminHandler>>(),
            clustered ? null : sp.GetRequiredService<LogManager>(),
            sp.GetRequiredService<IBrokerConfigView>().BrokerId));

        services.AddSingleton<IKafkaRequestHandler>(sp => new QuotaApiHandler(
            sp.GetRequiredService<IQuotaManager>(),
            sp.GetRequiredService<ILogger<QuotaApiHandler>>()));

        services.AddSingleton<IKafkaRequestHandler>(sp => new DelegationTokenApiHandler(
            sp.GetRequiredService<IDelegationTokenService>(),
            sp.GetRequiredService<ILogger<DelegationTokenApiHandler>>()));

        services.AddSingleton<IKafkaRequestHandler>(sp => new TelemetryApiHandler(
            sp.GetRequiredService<ILogger<TelemetryApiHandler>>(),
            sp.GetRequiredService<ClientTelemetryConfig>(),
            sp.GetRequiredService<ITelemetryIngestor>()));

        if (clustered)
        {
            // #72 Inc2 — the handler is a pure wire codec over the host's ClusterMembershipService
            // singleton (registered in the broker host BEFORE plugin activation): one registration
            // authority for both the Kafka and the native wire.
            services.AddSingleton<IKafkaRequestHandler>(sp => new ClusterMembershipHandler(
                sp.GetRequiredService<ClusterMembershipService>(),
                // Optional: a host that wires no coordinator cannot commit a registration, which is
                // what a non-controller answers anyway (#171).
                sp.GetService<BrokerRegistrationCoordinator>()));
        }

        // RaftApiHandler: RaftNode / RaftPersistence are optional (registered only under
        // host wiring). Resolve them nullably so the handler answers NotController otherwise.
        services.AddSingleton<IKafkaRequestHandler>(sp =>
        {
            var raftApiHandler = new RaftApiHandler(
                sp.GetRequiredService<IBrokerConfigView>(),
                sp.GetService<RaftNode>(),
                sp.GetRequiredService<ClusterState>(),
                sp.GetRequiredService<ILogger<RaftApiHandler>>());

            // DescribeQuorum is answered with the leader's view from every broker (#340).
            if (sp.GetService<ClusterController>() is { } controller)
                raftApiHandler.SetQuorumDescriber(controller);

            // The rights to the quorum and the record of its changes (#347), the same as the gRPC API asks.
            raftApiHandler.SetQuorumAccess(new QuorumAccess(sp.GetService<IAuthorizer>(), sp.GetService<IAuditLogger>()));
            return raftApiHandler;
        });

        if (clustered)
        {
            // ── Inter-broker wire codecs (relocated with the plugin, #59 b5) ─────────
            // #60 Inc5: registered KEYED — the unkeyed IIsrChangeNotifier is now the host's
            // GatedControllerReplicaRpc, which picks this wire client up as its Kafka-wire fallback
            // while the cluster is not yet finalized to the native inter-broker protocol.
            services.AddKeyedSingleton<IIsrChangeNotifier>(
                GatedControllerReplicaRpc.WireFallbackServiceKey,
                (sp, _) => new ControllerClient(
                    sp.GetRequiredService<ConnectionPool>(),
                    sp.GetRequiredService<ClusterState>(),
                    sp.GetRequiredService<ClusteringConfig>(),
                    sp.GetRequiredService<ILogger<ControllerClient>>()));

            // #60 Inc7: registered KEYED — the unkeyed ITransactionMarkerReplicator is the host's
            // GatedTransactionMarkerReplicator, which picks this wire replicator up as its Kafka-wire
            // fallback while the cluster is not yet finalized to the native inter-broker protocol.
            services.AddKeyedSingleton<ITransactionMarkerReplicator>(
                GatedTransactionMarkerReplicator.WireFallbackServiceKey,
                (sp, _) => new TransactionMarkerReplicator(
                    sp.GetRequiredService<ConnectionPool>(),
                    sp.GetRequiredService<ClusterState>(),
                    sp.GetRequiredService<IBrokerConfigView>().BrokerId,
                    sp.GetRequiredService<ILogger<TransactionMarkerReplicator>>()));
        }

        // ── The connection handler that owns the Kafka wire loop ─────────────────
        services.AddSingleton<IConnectionHandler>(sp =>
        {
            var view = sp.GetRequiredService<IBrokerConfigView>();
            var handler = new KafkaConnectionHandler(
                sp.GetServices<IKafkaRequestHandler>(),
                pipelineDepth,
                sp.GetService<IBrokerMetrics>(),
                sp.GetRequiredService<ILogger<KafkaConnectionHandler>>(),
                sp.GetService<ILogger<RequestDispatcher>>(),
                new KafkaAuthorization(
                    sp.GetService<IAuthorizer>(),
                    signInRequired: view.SaslEnabled && !view.AllowAnonymous,
                    view.AutoCreateTopics,
                    sp.GetRequiredService<LogManager>()));
            if (clustered)
                handler.WarnAboutUnservedApis();
            return handler;
        });
    }

    /// <summary>
    /// Registers the Kafka SASL stack (SCRAM stores + <see cref="SaslAuthenticator"/>). The concrete
    /// stores/authenticator moved into the plugin (#59 b5); config is read from the neutral view and
    /// IConfiguration since the broker's SecurityConfig type is not visible here.
    /// </summary>
    private static void RegisterSasl(IServiceCollection services, IConfiguration configuration)
    {
        // SCRAM stores holder — always registered; both entries null unless SASL is on and the
        // mechanism is in the allow-list. Registered even when SASL is off so SecurityApiHandler
        // can resolve it unconditionally (it gets nulls).
        services.AddSingleton(sp =>
        {
            var view = sp.GetRequiredService<IBrokerConfigView>();
            if (!view.SaslEnabled)
                return new ScramStores(null, null, null);

            var logger = sp.GetRequiredService<ILogger<SaslAuthenticator>>();
            var mechanisms = view.SaslMechanisms;
            ScramCredentialStore? sha256 = null;
            ScramCredentialStore? sha512 = null;
            if (mechanisms.Contains(SaslAuthenticator.MechanismScramSha256, StringComparer.OrdinalIgnoreCase))
            {
                sha256 = new ScramCredentialStore(hashAlgorithm: HashAlgorithmName.SHA256);
                logger.LogInformation("SCRAM-SHA-256 store initialised");
            }
            if (mechanisms.Contains(SaslAuthenticator.MechanismScramSha512, StringComparer.OrdinalIgnoreCase))
            {
                sha512 = new ScramCredentialStore(hashAlgorithm: HashAlgorithmName.SHA512);
                logger.LogInformation("SCRAM-SHA-512 store initialised");
            }
            // Who is allowed to add users has to sign in first, so with SCRAM alone the first ones come from here.
            foreach (var (user, password) in InlineUsers(configuration, logger))
            {
                sha256?.AddUser(user, password);
                sha512?.AddUser(user, password);
            }

            // Behind the users of the configuration: a password that was changed while the broker ran is the later one.
            ScramCredentialFile? file = null;
            if (configuration.GetValue<string?>("Surgewave:Security:ScramCredentialsFile") is { Length: > 0 } path)
            {
                file = new ScramCredentialFile(path);
                if (sha256 is not null)
                    file.LoadInto(sha256, SaslAuthenticator.MechanismScramSha256);
                if (sha512 is not null)
                    file.LoadInto(sha512, SaslAuthenticator.MechanismScramSha512);
            }

            return new ScramStores(sha256, sha512, file);
        });

        var saslEnabled = configuration.GetValue<bool>("Surgewave:Security:SaslEnabled", false);
        if (saslEnabled)
        {
            services.AddHttpClient();
            services.AddSingleton(sp => BuildSaslAuthenticator(sp, configuration));
            services.AddSingleton<ISaslSignIn>(sp => new SaslSignIn(sp.GetRequiredService<SaslAuthenticator>()));
        }
    }

    /// <summary>The users of the configuration, <c>name:password</c> each. The first colon divides them: a password may have more.</summary>
    private static IEnumerable<(string User, string Password)> InlineUsers(IConfiguration configuration, ILogger logger)
    {
        var entries = configuration.GetSection("Surgewave:Security:Users").Get<string[]>() ?? [];
        for (var i = 0; i < entries.Length; i++)
        {
            var colon = entries[i].IndexOf(':', StringComparison.Ordinal);
            if (colon > 0)
                yield return (entries[i][..colon], entries[i][(colon + 1)..]);
            else
                logger.LogWarning("Surgewave:Security:Users:{Index} is not of the form name:password and is ignored", i);
        }
    }

    private static SaslAuthenticator BuildSaslAuthenticator(IServiceProvider sp, IConfiguration configuration)
    {
        var view = sp.GetRequiredService<IBrokerConfigView>();
        var logger = sp.GetRequiredService<ILogger<SaslAuthenticator>>();

        var mechanisms = view.SaslMechanisms;
        var credentialsFile = configuration.GetValue<string?>("Surgewave:Security:CredentialsFile");

        var credentialStore = new CredentialStore(credentialsFile);
        foreach (var (user, password) in InlineUsers(configuration, logger))
            credentialStore.AddUser(user, password);

        // OAUTHBEARER (KIP-936): stand up a JWT validator + frame parser only when the mechanism is
        // in the allow-list and the OIDC/JWKS config is present; otherwise the mechanism is rejected.
        OAuthBearerAuthenticator? oauthBearer = null;
        var oauth = configuration.GetSection("Surgewave:Security:OAuthBearer").Get<OAuthBearerConfig>() ?? new OAuthBearerConfig();
        if (oauth.Enabled
            && mechanisms.Contains(SaslAuthenticator.MechanismOAuthBearer, StringComparer.OrdinalIgnoreCase))
        {
            var oauthHttp = sp.GetRequiredService<IHttpClientFactory>().CreateClient("oauthbearer-jwks");
            oauthHttp.Timeout = TimeSpan.FromSeconds(30);
            var validator = new JwksTokenValidator(oauth, sp.GetRequiredService<ILogger<JwksTokenValidator>>(), oauthHttp);
            oauthBearer = new OAuthBearerAuthenticator(validator, oauth);
            logger.LogInformation(
                "OAUTHBEARER enabled (issuer={Issuer}, jwksUri={Jwks}, principalClaim={Claim})",
                oauth.ValidIssuer ?? oauth.OidcAuthority ?? "(none)",
                oauth.JwksUri ?? "(via discovery)",
                oauth.PrincipalClaim);
        }

        var scram = sp.GetRequiredService<ScramStores>();
        var authenticator = new SaslAuthenticator(
            credentialStore,
            mechanisms,
            scramSha256Store: scram.Sha256,
            scramSha512Store: scram.Sha512,
            oauthBearer: oauthBearer);
        logger.LogInformation("SASL authentication enabled with mechanisms: {Mechanisms}",
            string.Join(", ", mechanisms));
        return authenticator;
    }
}

/// <summary>
/// Holds the two optional SCRAM credential stores, and the file their users are kept in, as a single DI service so the
/// <see cref="SaslAuthenticator"/> and the SecurityApiHandler (AlterUserScramCredentials, KIP-554)
/// share the SAME instances. Either entry is null when the mechanism is not in the allow-list.
/// </summary>
internal sealed record ScramStores(ScramCredentialStore? Sha256, ScramCredentialStore? Sha512, ScramCredentialFile? File);
