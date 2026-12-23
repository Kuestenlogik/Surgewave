using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Connect;
using Kuestenlogik.Surgewave.Connect.Pipelines;
using Kuestenlogik.Surgewave.Connect.Pipelines.Chat;
using Kuestenlogik.Surgewave.Plugins;

namespace Kuestenlogik.Surgewave.Broker.EmbeddedConnect;

/// <summary>
/// The embedded Connect worker and the pipelines while they run on this broker. Each run reads the stores anew: another
/// broker may have run them in between.
/// </summary>
internal sealed partial class ConnectRun : IAsyncDisposable
{
    // In the order they were made; stopped the other way round.
    private readonly List<IAsyncDisposable> _parts;
    private readonly PipelineOrchestrator _orchestrator;
    private readonly PipelineChatManager _chat;

    private ConnectRun(ConnectWorker worker, PipelineOrchestrator orchestrator, PipelineChatManager chat, List<IAsyncDisposable> parts)
    {
        Worker = worker;
        _orchestrator = orchestrator;
        _chat = chat;
        _parts = parts;
    }

    public ConnectWorker Worker { get; }

    /// <summary>
    /// Starts the worker with the stored connectors, then the pipelines, and puts them behind the pipeline endpoints.
    /// </summary>
    public static async Task<ConnectRun> StartAsync(
        BrokerConfig config, ConnectWorkerConfig workerConfig, PluginDiscovery plugins, ILoggerFactory loggers, CancellationToken cancellationToken)
    {
        var logger = loggers.CreateLogger<ConnectRun>();
        var metrics = new PipelineMetricsCollector();
        var parts = new List<IAsyncDisposable>();
        try
        {
            var client = await ConnectAsync(config, cancellationToken).ConfigureAwait(false);
#pragma warning disable CA2000 // Disposed with the run, or below when the start fails.
            var worker = new ConnectWorker(workerConfig, client, loggers.CreateLogger<ConnectWorker>(),
                new ConnectWorkerServices { MetricsCollector = metrics }, ownsClient: true);
            parts.Add(worker);
            worker.SetTypeResolver(plugins.LoadPluginType);
            await worker.StartAsync(cancellationToken).ConfigureAwait(false);
            LogWorkerStarted(logger);

            var store = new PipelineStore(workerConfig, loggers.CreateLogger<PipelineStore>());
            parts.Add(store);
            var topics = new PipelineTopicManager(workerConfig, loggers.CreateLogger<PipelineTopicManager>());
            parts.Add(topics);
            var orchestrator = new PipelineOrchestrator(
                store, topics, worker, plugins, loggers.CreateLogger<PipelineOrchestrator>(), metrics);
            parts.Add(orchestrator);
            await orchestrator.InitializeAsync(cancellationToken).ConfigureAwait(false);

            var chat = new PipelineChatManager(workerConfig, loggers.CreateLogger<PipelineChatManager>());
            parts.Add(chat);
#pragma warning restore CA2000

            // Last: from here /api/pipelines answers, with the pipelines loaded.
            PipelineChatManagerHolder.Instance = chat;
            PipelineOrchestratorHolder.Instance = orchestrator;
            LogPipelinesStarted(logger);
            return new ConnectRun(worker, orchestrator, chat, parts);
        }
        catch
        {
            await DisposeAsync(parts).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// A client of the broker's own listener over the native protocol, which shares its socket with the Kafka wire: the
    /// broker does not depend on the Kafka client library and its binary stays free of it (#59).
    /// </summary>
    public static async Task<ISurgewaveClient> ConnectAsync(BrokerConfig config, CancellationToken cancellationToken)
    {
        var builder = SurgewaveClient.Create(config.LocalListenerAddress()).UseSurgewaveProtocol();
        if (SaslOptions.From(config.Connect.SaslMechanism, config.Connect.SaslUsername, config.Connect.SaslPassword) is { } user)
            builder.WithSasl(user.Mechanism, user.Username, user.Password);
        var client = await builder.BuildAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await client.ConnectAsync(cancellationToken).ConfigureAwait(false);
            return client;
        }
        catch
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Takes the endpoints away from the pipelines, then stops these and the connectors. What is stored of them stays
    /// as it is: the next run, here or on another broker, starts from it.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (ReferenceEquals(PipelineOrchestratorHolder.Instance, _orchestrator))
            PipelineOrchestratorHolder.Instance = null;
        if (ReferenceEquals(PipelineChatManagerHolder.Instance, _chat))
            PipelineChatManagerHolder.Instance = null;
        await DisposeAsync(_parts).ConfigureAwait(false);
    }

    private static async Task DisposeAsync(List<IAsyncDisposable> parts)
    {
        List<Exception>? failures = null;
        for (var i = parts.Count - 1; i >= 0; i--)
        {
            try
            {
                await parts[i].DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                (failures ??= []).Add(ex);
            }
        }
        if (failures is not null)
            throw new AggregateException("A part of the Connect worker did not stop cleanly.", failures);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka Connect framework started")]
    private static partial void LogWorkerStarted(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Pipeline Orchestration framework started")]
    private static partial void LogPipelinesStarted(ILogger logger);
}
