using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Broker.Configuration;
using Kuestenlogik.Surgewave.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>Kafka properties as an optional source of the broker's configuration (#70).</summary>
public sealed class KafkaPropertiesConfigurationTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-kafkaprops-").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Fact]
    public void WithoutProperties_NothingChanges()
    {
        using var configuration = Configuration("""{ "Surgewave": { "DefaultNumPartitions": 5 } }""");
        var sources = ((IConfigurationBuilder)configuration).Sources.Count;

        Assert.Null(configuration.AddKafkaProperties());
        Assert.Equal(sources, ((IConfigurationBuilder)configuration).Sources.Count);
        Assert.Equal(5, Bind(configuration).DefaultNumPartitions);
    }

    [Fact]
    public void TheFile_WinsOverTheJsonFiles_AndTheCommandLineOverIt()
    {
        var file = Write("server.properties", "num.partitions=7\nmin.insync.replicas=2\nzookeeper.connect=zk\n");
        using var configuration = Configuration("""{ "Surgewave": { "DefaultNumPartitions": 5, "MinInSyncReplicas": 1, "Rack": "r" } }""",
            ("Surgewave:Kafka:PropertiesFile", file), ("Surgewave:MinInSyncReplicas", "3"));

        var translation = configuration.AddKafkaProperties();
        var config = Bind(configuration);

        Assert.Equal(["zookeeper.connect"], translation!.Unknown);
        Assert.Equal(7, config.DefaultNumPartitions);
        Assert.Equal(3, config.MinInSyncReplicas);
        Assert.Equal("r", config.Rack);
    }

    [Fact]
    public void ASingleProperty_WinsOverTheFile()
    {
        var file = Write("server.properties", "num.partitions=7\nbroker.id=4\n");
        using var configuration = Configuration("""{ "Surgewave": { "Kafka": { "Properties": { "num.partitions": 8 } } } }""", ("Surgewave:Kafka:PropertiesFile", file));

        configuration.AddKafkaProperties();

        Assert.Equal(8, Bind(configuration).DefaultNumPartitions);
        Assert.Equal(4, Bind(configuration).BrokerId);
    }

    [Fact]
    public void AMissingFile_AndAPropertyThatCannotBeExpressed_StopTheBroker()
    {
        using var missing = Configuration("{}", ("Surgewave:Kafka:PropertiesFile", Path.Combine(_directory, "none")));
        Assert.Contains("does not exist", Assert.Throws<ValidationException>(() => missing.AddKafkaProperties()).Message, StringComparison.Ordinal);

        using var wrong = Configuration("{}", ("Surgewave:Kafka:Properties:log.dirs", "/a,/b"), ("Surgewave:Kafka:Properties:log.retention.ms", "5"));
        var message = Assert.Throws<ValidationException>(() => wrong.AddKafkaProperties()).Message;
        Assert.Contains("log.dirs", message, StringComparison.Ordinal);
        Assert.Contains("log.retention.ms", message, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryProperty_StandsForASettingTheBrokerHas()
    {
        var config = new BrokerConfig { Rack = "r", ClusterId = "c" };
        var missing = KafkaProperties.Names.Select(KafkaProperties.SettingOf).OfType<string>().Where(setting => BrokerSettings.Read(config, setting) is null);

        Assert.Empty(missing);
    }

    private static BrokerConfig Bind(ConfigurationManager configuration)
        => configuration.GetSection(BrokerConfig.SectionName).Get<BrokerConfig>() ?? new BrokerConfig();

    private string Write(string name, string content)
    {
        var path = Path.Combine(_directory, name);
        File.WriteAllText(path, content);
        return path;
    }

    private ConfigurationManager Configuration(string json, params (string Key, string Value)[] commandLine)
    {
        var configuration = new ConfigurationManager();
        configuration.AddJsonFile(Write("appsettings.json", json), optional: false);
        configuration.AddCommandLine([.. commandLine.Select(c => $"--{c.Key}={c.Value}")]);
        return configuration;
    }
}
