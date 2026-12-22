using Kuestenlogik.Surgewave.Plugins.Packaging;
using Kuestenlogik.Surgewave.Control.Components;
using Kuestenlogik.Surgewave.Control.Hubs;
using Kuestenlogik.Surgewave.Control.Models.Assistant;
using Kuestenlogik.Surgewave.Control.Security;
using Kuestenlogik.Surgewave.Control.Services;
using Kuestenlogik.Surgewave.Control.Models.Marketplace;
using Kuestenlogik.Surgewave.Control.Services.Alerting;
using Kuestenlogik.Surgewave.Control.Services.Assistant;
using Kuestenlogik.Surgewave.Control.Services.Collaboration;
using Kuestenlogik.Surgewave.Control.Services.Security;
using Kuestenlogik.Surgewave.Control.Services.Timeline;
using Kuestenlogik.Surgewave.Control.State;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using MudBlazor.Services;
using Blazored.LocalStorage;

var builder = WebApplication.CreateBuilder(args);

// Enable static web assets in development (for NuGet packages like MudBlazor, Z.Blazor.Diagrams)
// In production, assets are included via dotnet publish
if (builder.Environment.IsDevelopment())
{
    builder.WebHost.UseStaticWebAssets();
}

// Bind auth configuration
var authConfig = new SurgewaveAuthConfig();
builder.Configuration.GetSection(SurgewaveAuthConfig.SectionName).Bind(authConfig);
builder.Services.Configure<SurgewaveAuthConfig>(builder.Configuration.GetSection(SurgewaveAuthConfig.SectionName));

// Configure authentication (only when enabled)
if (authConfig.Enabled && authConfig.Providers.Length > 0)
{
    var authBuilder = builder.Services.AddAuthentication(options =>
    {
        options.DefaultScheme = CookieAuthenticationDefaults.AuthenticationScheme;

        if (authConfig.IsSingleProvider)
        {
            var single = authConfig.Providers[0];
            // Single provider: direct challenge to the named OIDC scheme (SAML/LDAP use cookie challenge)
            options.DefaultChallengeScheme = single.Type is AuthProviderType.Saml or AuthProviderType.Ldap
                ? CookieAuthenticationDefaults.AuthenticationScheme
                : SchemeNames.OidcScheme(single.Name);
        }
        else
        {
            // Multi provider: cookie challenge → login page with provider selection
            options.DefaultChallengeScheme = CookieAuthenticationDefaults.AuthenticationScheme;
        }
    });

    authBuilder.AddSurgewaveProviders(authConfig, builder.Services);

    if (authConfig.HasSamlProvider || authConfig.HasLdapProvider)
    {
        builder.Services.AddControllers();
    }

    // Register all claims transformers as concrete types, composite as IClaimsTransformation
    builder.Services.AddTransient<KeycloakClaimsTransformation>();
    builder.Services.AddTransient<EntraIdClaimsTransformation>();
    builder.Services.AddTransient<SamlClaimsTransformation>();
    builder.Services.AddTransient<OktaClaimsTransformation>();
    builder.Services.AddTransient<GoogleClaimsTransformation>();
    builder.Services.AddTransient<LdapClaimsTransformation>();
    // The composite (provider routing) runs first; the store transformation
    // wraps it and adds server-side role claims. The wrapper is the single
    // registered IClaimsTransformation so both run on every authentication.
    builder.Services.AddTransient<CompositeClaimsTransformation>();
    builder.Services.AddSingleton(sp => new RoleClaimAugmenter(sp.GetRequiredService<IRoleService>(), authConfig.AdminRole));
    builder.Services.AddTransient<IClaimsTransformation, StoreRoleClaimsTransformation>();

    builder.Services.AddHttpContextAccessor();
    builder.Services.AddTransient<BearerTokenDelegatingHandler>();
}

// CascadingAuthenticationState + authorization policies must ALWAYS be registered:
// 19 pages use <AuthorizeView Policy="XxxManage">. Without the cascading provider
// rendering crashes with "Authorization requires a cascading parameter of
// type Task<AuthenticationState>"; without registered policies it crashes with
// "The AuthorizationPolicy named: 'XxxManage' was not found." — even when auth is disabled globally.
// With auth disabled the role check fails and the <NotAuthorized> fragment renders.
builder.Services.AddCascadingAuthenticationState();
builder.Services.AddAuthorizationBuilder()
    .AddSurgewavePolicies(authConfig);

// Server-side RBAC store (#37): roles + user assignments persist on the Control
// host and are enforced via StoreRoleClaimsTransformation, replacing the old
// browser-only RoleManagement preview. Registered always so the page can manage
// roles even with auth off (enforcement only kicks in once auth is enabled).
var roleStorePath = builder.Configuration["Surgewave:Roles:StorePath"] ?? Path.Combine("data", "roles.json");
if (!Path.IsPathRooted(roleStorePath))
    roleStorePath = Path.Combine(builder.Environment.ContentRootPath, roleStorePath);
builder.Services.AddSingleton(sp => new RoleStore(roleStorePath, sp.GetRequiredService<ILogger<RoleStore>>()));
builder.Services.AddSingleton<IRoleService, RoleService>();

// Add MudBlazor services
builder.Services.AddMudServices(config =>
{
    config.SnackbarConfiguration.PositionClass = MudBlazor.Defaults.Classes.Position.BottomRight;
    config.SnackbarConfiguration.PreventDuplicates = false;
    config.SnackbarConfiguration.NewestOnTop = true;
    config.SnackbarConfiguration.ShowCloseIcon = true;
    config.SnackbarConfiguration.VisibleStateDuration = 5000;
});

// Add Blazored LocalStorage
builder.Services.AddBlazoredLocalStorage();

// Add Razor components with interactive server-side rendering
builder.Services.AddRazorComponents()
    .AddInteractiveServerComponents();

// Configure HTTP client for Gateway/Broker API.
// Broker:ApiUrl is the broker's REST endpoint. appsettings.json names the one of a broker with its shipped
// settings, http on :9093; appsettings.Development.json the one of a broker in the Development environment,
// https on :9093 with the development certificate (the broker's Surgewave:GrpcUseTls).
var brokerApiUrl = builder.Configuration["Broker:ApiUrl"] ?? "http://localhost:9093";

void ConfigureHttpClient(HttpClient client, int timeoutSeconds = 30)
{
    client.BaseAddress = new Uri(brokerApiUrl);
    client.Timeout = TimeSpan.FromSeconds(timeoutSeconds);
}

IHttpClientBuilder AddBearerTokenHandler(IHttpClientBuilder clientBuilder)
{
    if (authConfig.Enabled)
        clientBuilder.AddHttpMessageHandler<BearerTokenDelegatingHandler>();
    return clientBuilder;
}

AddBearerTokenHandler(builder.Services.AddHttpClient<ISurgewaveApiClient, SurgewaveApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IPipelineApiClient, PipelineApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IConnectorRegistryService, ConnectorRegistryService>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IAclApiClient, AclApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IQuotaApiClient, QuotaApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IBandwidthQuotaApiClient, BandwidthQuotaApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<ISchemaRegistryClient, SchemaRegistryClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IAuditApiClient, AuditApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<ILicenseApiClient, LicenseApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IMetricsClient, MetricsClient>(c => ConfigureHttpClient(c, 10)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IChatApiClient, ChatApiClient>(c => ConfigureHttpClient(c, 120)));
AddBearerTokenHandler(builder.Services.AddHttpClient<ITrustStoreApiClient, TrustStoreApiClient>(c => ConfigureHttpClient(c, 10)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IRepositoryApiClient, RepositoryApiClient>(c => ConfigureHttpClient(c, 10)));
AddBearerTokenHandler(builder.Services.AddHttpClient<IKvApiClient, KvApiClient>(c => ConfigureHttpClient(c)));
AddBearerTokenHandler(builder.Services.AddHttpClient<ITransactionsApiClient, TransactionsApiClient>(c => ConfigureHttpClient(c)));

// Named client "SurgewaveApi" + raw HttpClient (@inject HttpClient) — both with the
// broker BaseAddress, so pages without a typed SDK client (Operations,
// CDC, Queue, IntentTopicCreator, SchemaEvolution, Wasm) can call relative /api/* paths
// against the broker.
AddBearerTokenHandler(builder.Services.AddHttpClient("SurgewaveApi", c => ConfigureHttpClient(c)));
builder.Services.AddScoped(sp => sp.GetRequiredService<IHttpClientFactory>().CreateClient("SurgewaveApi"));

// Register application state
builder.Services.AddScoped<ClusterState>();
builder.Services.AddScoped<NotificationState>();
builder.Services.AddScoped<PluginChangeTracker>();
builder.Services.AddScoped<ShepherdService>();

// Register Marketplace service (singleton because it manages repository connections)
builder.Services.AddSingleton<IConnectorMarketplaceService, ConnectorMarketplaceService>();

// Register Marketplace config and Review service (scoped per Blazor circuit, uses browser LocalStorage)
var marketplaceConfig = builder.Configuration.GetSection("Surgewave:Marketplace").Get<MarketplaceConfig>() ?? new MarketplaceConfig();
builder.Services.AddSingleton(marketplaceConfig);
AddBearerTokenHandler(
    builder.Services.AddHttpClient<IReviewService, MarketplaceReviewService>(c => c.Timeout = TimeSpan.FromSeconds(15)));

// Register Agent config service
builder.Services.AddScoped<IAgentConfigService, AgentConfigService>();

// Register Pipeline advanced services
builder.Services.AddScoped<SchemaPreviewService>();
builder.Services.AddSingleton<PipelineLineageService>();

// Register Assistant services (scoped per Blazor circuit)
builder.Services.AddScoped<AssistantState>();
builder.Services.AddScoped<AssistantSettings>();
builder.Services.AddScoped<IMetricsAnalyzer, MetricsAnalyzer>();
builder.Services.AddScoped<ITuningAdvisor, TuningAdvisor>();
// The HttpClient factory stays static — no scoped service resolve.
// LlmClient uses absolute URLs from _settings.LlmEndpoint (see SendRequestAsync),
// BaseAddress is never needed; AssistantSettings is injected into LlmClient via the ctor.
builder.Services.AddHttpClient<ILlmClient, LlmClient>(client =>
{
    client.Timeout = TimeSpan.FromSeconds(60);
});
builder.Services.AddScoped<INlToSqlTranslator, NlToSqlTranslator>();
builder.Services.AddScoped<IAssistantService, AssistantService>();

// Register Timeline Debugger service
builder.Services.AddScoped<ITimelineService, TimelineService>();

// Register Collaboration services (SignalR for multi-user pipeline editing)
builder.Services.AddSignalR();
builder.Services.AddSingleton<CollaborationStateService>();

// Server-side alerting: rules/channels/history persist on the Control host and
// evaluate in the background, so alerts fire without an open browser (#38).
var alertingStorePath = builder.Configuration["Surgewave:Alerting:StorePath"] ?? Path.Combine("data", "alerts.json");
if (!Path.IsPathRooted(alertingStorePath))
    alertingStorePath = Path.Combine(builder.Environment.ContentRootPath, alertingStorePath);
builder.Services.AddHttpClient(AlertNotificationDispatcher.HttpClientName, c => c.Timeout = TimeSpan.FromSeconds(10));
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(sp => new AlertingStore(alertingStorePath, sp.GetRequiredService<ILogger<AlertingStore>>()));
builder.Services.AddSingleton<AlertNotificationDispatcher>();
builder.Services.AddSingleton<IAlertingService, AlertingService>();
var alertingIntervalSeconds = Math.Max(5, builder.Configuration.GetValue("Surgewave:Alerting:EvaluationIntervalSeconds", 30));
builder.Services.AddHostedService(sp => new AlertEvaluationWorker(
    sp.GetRequiredService<IAlertingService>(),
    sp.GetRequiredService<IServiceScopeFactory>(),
    TimeSpan.FromSeconds(alertingIntervalSeconds),
    sp.GetRequiredService<ILogger<AlertEvaluationWorker>>()));

// Control UI plugin discovery (Fleet, Schema Registry, etc.)
var controlPluginRegistry = new ControlPluginRegistry();
using (var lf = LoggerFactory.Create(b => b.AddConsole()))
{
    // Same scopes as the broker resolves (#158). The literal that stood here was
    // relative to the working directory, so Control listed a different set of
    // plugins than the broker it was managing whenever it was started from
    // somewhere else.
    controlPluginRegistry.DiscoverPlugins(
        SurgewavePluginDirectories.SearchOrder(
            builder.Configuration["Surgewave:PluginsDirectory"],
            builder.Configuration.GetValue("Surgewave:Plugins:AllowUserScope", true)),
        lf.CreateLogger<ControlPluginRegistry>());
}
builder.Services.AddSingleton(controlPluginRegistry);

builder.Services.AddHealthChecks();

var app = builder.Build();

// Configure the HTTP request pipeline
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error", createScopeForErrors: true);
    app.UseHsts();
}

app.UseHttpsRedirection();
app.UseStaticFiles();

if (authConfig.Enabled)
{
    app.UseAuthentication();
    app.UseAuthorization();
}

app.UseAntiforgery();

if (authConfig is { Enabled: true } && (authConfig.HasSamlProvider || authConfig.HasLdapProvider))
{
    app.MapControllers();
}

app.MapStaticAssets();

// What a probe asks (#274): that this process answers. Not the broker's state, for want of which nobody is helped by
// a restart of the UI; the pages show it. A probe on "/" rendered a page, which asks the broker.
app.MapHealthChecks("/health/live").AllowAnonymous();
app.MapHealthChecks("/health/ready").AllowAnonymous();

// Map SignalR hub for collaborative pipeline editing
app.MapHub<PipelineCollaborationHub>("/hubs/collaboration");

// MapRazorComponents by default scans only the app assembly for @page components.
// AddAdditionalAssemblies registers the plugin assemblies from the
// ControlPluginRegistry so premium pages (Surgewave.Functions / .Replication
// / .Governance / .Ai) expose their @page routes — otherwise /agents,
// /functions etc. return 404 although the plugins are correctly discovered and
// referenced in Router.AdditionalAssemblies.
var pages = app.MapRazorComponents<App>()
    .AddInteractiveServerRenderMode()
    .AddAdditionalAssemblies([.. controlPluginRegistry.PageAssemblies]);

// With authentication off there is no scheme that could challenge: a page that names a policy would answer 500. The
// router checks the policy and says what is missing.
if (!authConfig.Enabled)
    pages.AllowAnonymous();

app.Run();
