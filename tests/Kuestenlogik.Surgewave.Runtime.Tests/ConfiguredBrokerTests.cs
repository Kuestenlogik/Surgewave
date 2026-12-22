using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>A broker in the process of its host, configured from the host's configuration (#206).</summary>
public sealed class ConfiguredBrokerTests
{
    [Fact]
    [Trait("Category", TestCategories.Unit)]
    public void ASettingTheSectionDoesNotName_KeepsTheEmbeddedDefault()
    {
        var options = SurgewaveRuntime.CreateBuilder().WithConfiguration(Section(("BrokerId", "7"))).Build();

        Assert.Equal(7, options.BrokerId);
        // The broker application's defaults are localhost:9092 and ./data.
        Assert.Equal("127.0.0.1", options.Host);
        Assert.Equal(0, options.Port);
        Assert.Equal(0, options.ReplicationPort);
        Assert.Null(options.DataDirectory);
        Assert.False(options.EnableCluster);
    }

    [Fact]
    [Trait("Category", TestCategories.Unit)]
    public void TheSectionsNames_AreThoseOfTheBrokerApplication_AndALaterCallWins()
    {
        var options = SurgewaveRuntime.CreateBuilder()
            .WithPort(1)
            .WithConfiguration(Section(
                ("Port", "19092"), ("ReplicationPort", "19192"), ("DataDirectory", "/data"), ("StorageEngine", "memory"),
                ("LogRetentionHours", "12"), ("ClusterNodes", "1:a:1:2, 2:b:1:2"), ("ControllerQuorumVoters", "1@a:2,2@b:2"),
                ("Kafka:Enabled", "false"), ("Security:SaslEnabled", "true"), ("GroupInitialRebalanceDelayMs", "250")))
            .WithDataDirectory("/elsewhere")
            .Build();

        Assert.Equal(19092, options.Port);
        Assert.Equal(19192, options.ReplicationPort);
        Assert.Equal("/elsewhere", options.DataDirectory);
        Assert.Equal("memory", options.StorageEngine);
        Assert.Equal(12, options.RetentionHours);
        Assert.True(options.EnableCluster);
        Assert.Equal(["1:a:1:2", "2:b:1:2"], options.ClusterNodes);
        Assert.Equal("1@a:2,2@b:2", options.ControllerQuorumVoters);
        Assert.False(options.EnableKafka);
        Assert.True(options.EnableSasl);
        Assert.Equal(TimeSpan.FromMilliseconds(250), options.InitialRebalanceDelay);
    }

    [Theory(Timeout = 120_000)]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", TestCategories.Integration)]
    public async Task ABrokerOfTheHost_IsReadyInItsHealthChecks_AndKeepsItsFilesWithItsData(bool clustered)
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var directory = Directory.CreateTempSubdirectory("surgewave-configured-").FullName;
        try
        {
            var replicationPort = TestPorts.Reserve();
            var builder = Host.CreateApplicationBuilder();
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Node:Messaging:DataDirectory"] = directory,
                ["Node:Messaging:Audit:Enabled"] = "true",
                ["Node:Messaging:ReplicationPort"] = $"{replicationPort}",
                ["Node:Messaging:ControllerQuorumVoters"] = clustered ? $"0@127.0.0.1:{replicationPort}" : "",
            });
            builder.AddSurgewaveBroker("Node:Messaging");
            builder.Services.AddHealthChecks().AddSurgewaveBroker();
            using var host = builder.Build();
            var health = host.Services.GetRequiredService<HealthCheckService>();
            Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(cancellationToken)).Status);

            await host.StartAsync(cancellationToken);

            Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(cancellationToken)).Status);
            Assert.Equal(clustered, host.Services.GetRequiredService<SurgewaveRuntime>().IsClusterEnabled);
            // Beside the process before: the broker application's default is ./logs.
            Assert.True(File.Exists(Path.Combine(directory, "logs", "audit.log")));

            await host.StopAsync(cancellationToken);
            Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(cancellationToken)).Status);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>What watches several brokers looks at one that has just been stopped, too.</summary>
    [Fact(Timeout = 60_000)]
    [Trait("Category", TestCategories.Integration)]
    public async Task AStoppedBroker_StillSaysWhatItWas()
    {
        var broker = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage().Build().StartAsync(TestContext.Current.CancellationToken);
        var clusterId = broker.ClusterIdentity.ClusterId;

        await broker.DisposeAsync();

        Assert.Equal(clusterId, broker.ClusterIdentity.ClusterId);
        Assert.Empty(broker.ConsumerGroups);
        Assert.NotNull(broker.ConsumerGroupsChanged);
        Assert.NotNull(broker.LogManager.TopicsChanged);
        Assert.Null(broker.ClusterState);
    }

    /// <summary>
    /// The parts of the broker are made in one place, for every host (#206). They were made in two, and a fix had to
    /// land in both: what one host had and the other did not was found by whoever ran that one.
    /// </summary>
    [Fact]
    [Trait("Category", TestCategories.Unit)]
    public void NoHostMakesAPartOfTheBrokerItself()
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (root is not null && !File.Exists(Path.Combine(root.FullName, "Kuestenlogik.Surgewave.slnx")))
            root = root.Parent;
        Assert.NotNull(root);

        string[] parts =
        [
            "ClusterController", "ReplicaManager", "ReplicationServer", "HeartbeatManager", "RaftNode", "BrokerLifecycleLoop",
            "BrokerSessionSweeper", "OffsetStore", "TransactionCoordinator", "ConsumerGroupCoordinator", "ShareGroupCoordinator",
            "NativeGroupCoordinator", "LogManager", "SurgewaveBroker", "DataApiHandler",
        ];
        var made = new[] { "Kuestenlogik.Surgewave.Broker.App", "Kuestenlogik.Surgewave.Runtime", "Kuestenlogik.Surgewave.Hosting" }
            .SelectMany(project => Directory.EnumerateFiles(Path.Combine(root.FullName, "src", project), "*.cs", SearchOption.AllDirectories))
            .SelectMany(file => parts
                .Where(part => File.ReadAllText(file).Contains($"new {part}(", StringComparison.Ordinal))
                .Select(part => $"{Path.GetFileName(file)}: {part}"));

        Assert.Empty(made);
    }

    private static IConfigurationSection Section(params (string Key, string Value)[] settings)
        => new ConfigurationBuilder()
            .AddInMemoryCollection(settings.Select(s => KeyValuePair.Create<string, string?>($"Any:{s.Key}", s.Value)))
            .Build().GetSection("Any");
}
