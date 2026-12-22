using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Connect;
using Kuestenlogik.Surgewave.Connect.Pipelines;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Plugins.Configuration;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// What a Connect worker has stored is there when the next one starts, and what was deleted is not (#282): the deletion
/// of a connector could not be stored, and a configuration that was changed was changed in memory.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class ConnectorsOutliveTheirWorkerTests
{
    private static readonly string Class = typeof(RecordingConnector).AssemblyQualifiedName!;

    [Fact(Timeout = 60_000)]
    public async Task AConnectorIsBackWithTheNextWorker_UntilItIsDeleted()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartBrokerAsync(ct);

        await using (var worker = await StartWorkerAsync(broker, ct))
        {
            await worker.CreateConnectorAsync("kept", Class, Config("a"));
            await worker.CreateConnectorAsync("deleted", Class, Config("a"));
            await worker.StopConnectorAsync("deleted");
        }

        await using (var worker = await StartWorkerAsync(broker, ct))
        {
            Assert.Equal(["kept"], worker.ListConnectors());
            Assert.Equal("a", worker.GetConnectorStatus("kept")!.Config["value"]);
            await worker.StopConnectorAsync("kept");
        }

        await using var last = await StartWorkerAsync(broker, ct);
        Assert.Empty(last.ListConnectors());
    }

    [Fact(Timeout = 60_000)]
    public async Task AChangedConfigurationReachesTheTasksAndTheStore()
    {
        var ct = TestContext.Current.CancellationToken;
        var name = $"changed-{Guid.NewGuid():N}";
        await using var broker = await StartBrokerAsync(ct);

        await using (var worker = await StartWorkerAsync(broker, ct))
        {
            await worker.CreateConnectorAsync(name, Class, Config("a", ("name", name)));
            await worker.UpdateConnectorConfigAsync(name, new() { ["value"] = "b" });
            Assert.Equal("b", RecordingTask.Values[name]);

            await worker.ReplaceConnectorConfigAsync(name, Config("c", ("name", name)));
            Assert.Equal("c", RecordingTask.Values[name]);
            Assert.Equal(Class, worker.GetConnectorStatus(name)!.Config["connector.class"]);

            // One it does not start with leaves it as it was.
            await Assert.ThrowsAsync<ArgumentException>(() => worker.ReplaceConnectorConfigAsync(name, Config("refused", ("name", name))));
            Assert.Equal("c", RecordingTask.Values[name]);
            Assert.Equal("Running", worker.GetConnectorStatus(name)!.State);
        }

        await using var next = await StartWorkerAsync(broker, ct);
        Assert.Equal("c", next.GetConnectorStatus(name)!.Config["value"]);
    }

    [Fact(Timeout = 60_000)]
    public async Task ARunningPipelineIsBackWithTheNextWorker()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartBrokerAsync(ct);
        string id;

        await using (var worker = await StartWorkerAsync(broker, ct))
        await using (var pipelines = await StartPipelinesAsync(broker, worker, ct))
        {
            id = (await pipelines.CreateAsync(
                "p", null, [new PipelineNode { Id = "n1", ConnectorType = Class, Config = Config("a"), X = 0, Y = 0 }], [], cancellationToken: ct)).Id;
            await pipelines.StartAsync(id, cancellationToken: ct);
            Assert.Single(worker.ListConnectors());
        }

        await using (var worker = await StartWorkerAsync(broker, ct))
        {
            // The pipeline starts its connectors: the worker by itself has none of them.
            Assert.Empty(worker.ListConnectors());
            await using var pipelines = await StartPipelinesAsync(broker, worker, ct);
            Assert.Equal(PipelineStatus.Running, pipelines.Get(id)!.Status);
            Assert.Single(worker.ListConnectors());
        }
    }

    private static Task<SurgewaveRuntime> StartBrokerAsync(CancellationToken ct)
        => SurgewaveRuntime.CreateBuilder().WithPort(0).WithAutoCreateTopics(false).WithStorageEngine(StorageEngines.Memory)
            .Build().StartAsync(ct);

    private static async Task<ConnectWorker> StartWorkerAsync(SurgewaveRuntime broker, CancellationToken ct)
    {
        var client = await SurgewaveClient.Create(broker.BootstrapServers).UseSurgewaveProtocol().BuildAsync(ct);
        await client.ConnectAsync(ct);
        var worker = new ConnectWorker(
            WorkerConfig(broker), client, NullLogger<ConnectWorker>.Instance, new ConnectWorkerServices(), ownsClient: true);
        await worker.StartAsync(ct);
        return worker;
    }

    private static async Task<PipelineOrchestrator> StartPipelinesAsync(SurgewaveRuntime broker, ConnectWorker worker, CancellationToken ct)
    {
        var config = WorkerConfig(broker);
        var pipelines = new PipelineOrchestrator(
            new PipelineStore(config, NullLogger<PipelineStore>.Instance),
            new PipelineTopicManager(config, NullLogger<PipelineTopicManager>.Instance),
            worker, new PluginDiscovery(new PluginLoader(NullLogger<PluginLoader>.Instance), NullLogger<PluginDiscovery>.Instance), NullLogger<PipelineOrchestrator>.Instance);
        await pipelines.InitializeAsync(ct);
        return pipelines;
    }

    private static ConnectWorkerConfig WorkerConfig(SurgewaveRuntime broker)
        => new() { BootstrapServers = broker.BootstrapServers, OffsetsTopicPartitions = 1, StatusTopicPartitions = 1 };

    private static Dictionary<string, string> Config(string value, params (string Key, string Value)[] more)
    {
        var config = new Dictionary<string, string> { ["value"] = value };
        foreach (var (key, given) in more)
            config[key] = given;
        return config;
    }

    /// <summary>A source without records, whose task says which value it was started with.</summary>
    public sealed class RecordingConnector : SourceConnector
    {
        private IDictionary<string, string> _config = new Dictionary<string, string>();

        public override string Version => "1";
        public override Type TaskClass => typeof(RecordingTask);
        public override ConfigDef Config => new();

        public override void Start(IDictionary<string, string> config)
        {
            if (config["value"] == "refused")
                throw new ArgumentException("This value is refused");
            _config = config;
        }

        public override void Stop()
        {
        }

        public override IReadOnlyList<IDictionary<string, string>> TaskConfigs(int maxTasks) => [_config];
    }

    public sealed class RecordingTask : SourceTask
    {
        public static ConcurrentDictionary<string, string> Values { get; } = new();

        public override string Version => "1";

        public override void Start(IDictionary<string, string> config) => Values[config["name"]] = config["value"];

        public override void Stop()
        {
        }

        public override async Task<IReadOnlyList<SourceRecord>> PollAsync(CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
            return [];
        }
    }
}
