using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The configuration is Surgewave's own, and Kafka's names are a translation on top (#70): the shipped broker starts
/// from a <c>server.properties</c>, and a broker without the Kafka protocol goes by its own names alone.
/// </summary>
[Trait("Category", "Integration")]
public sealed class KafkaPropertiesTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_directory, recursive: true); } catch (IOException) { /* the broker's last writes */ }
    }

    [Fact(Timeout = 120_000)]
    public async Task TheBroker_StartsFromAServerProperties()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await BrokerProcess.StartAsync(Path.Combine(_directory, "data"), ct,
            $"--Surgewave:Kafka:PropertiesFile={await WriteAsync("num.partitions=7\nbroker.id=3\nlog.retention.ms=7200000\nzookeeper.connect=zk:2181\n", ct)}");
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
        var resource = new ConfigResource { Type = ResourceType.Broker, Name = "3" };

        Assert.Contains("ignored: zookeeper.connect", broker.Log, StringComparison.Ordinal);
        Assert.Equal("7", (await DescribeAsync(admin, resource))["num.partitions"].Value);
        Assert.Equal("7200000", (await DescribeAsync(admin, resource))["log.retention.ms"].Value);

        await admin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
        {
            [resource] = [new ConfigEntry { Name = "num.partitions", Value = "9", IncrementalOperation = AlterConfigOpType.Set }],
        });
        Assert.Equal("9", (await DescribeAsync(admin, resource))["num.partitions"].Value);

        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.KafkaPort);
        await client.ConnectAsync(ct);
        var own = await client.Admin.DescribeBrokerConfigAsync(-1, ["DefaultNumPartitions"], ct);
        Assert.Equal("9", Assert.Single(own).Value.Value);
        Assert.Equal("DefaultNumPartitions", own.Keys.Single());

        await admin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
        {
            [resource] = [new ConfigEntry { Name = "num.partitions", IncrementalOperation = AlterConfigOpType.Delete }],
        });
        Assert.Equal("7", (await DescribeAsync(admin, resource))["num.partitions"].Value);
    }

    [Fact(Timeout = 120_000)]
    public async Task ABrokerWithoutTheKafkaProtocol_GoesByItsOwnNames()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await BrokerProcess.StartAsync(Path.Combine(_directory, "data"), ct, "--Surgewave:Kafka:Enabled=false");
        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };

        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.KafkaPort);
        await client.ConnectAsync(ct);
        var configs = await client.Admin.DescribeBrokerConfigAsync(-1, cancellationToken: ct);

        Assert.Contains("DefaultNumPartitions", configs.Keys);
        Assert.DoesNotContain("num.partitions", configs.Keys);

        var described = await http.GetStringAsync(new Uri("/v3/brokers/0/configs", UriKind.Relative), ct);
        Assert.Contains("\"DefaultNumPartitions\"", described, StringComparison.Ordinal);
        Assert.DoesNotContain("num.partitions", described, StringComparison.Ordinal);

        // The CLI changes it over the native protocol, and gives it back.
        string[] cli = ["broker", "config", "alter", "--bootstrap-server", broker.BootstrapServers];
        var (exitCode, output) = await SurgewaveCli.RunAsync(ct, [.. cli, "--set", "DefaultNumPartitions=4"]);
        Assert.True(exitCode == 0, output);
        Assert.Equal("4", (await client.Admin.DescribeBrokerConfigAsync(-1, ["DefaultNumPartitions"], ct))["DefaultNumPartitions"].Value);
        (exitCode, output) = await SurgewaveCli.RunAsync(ct, [.. cli, "--delete", "DefaultNumPartitions"]);
        Assert.True(exitCode == 0, output);
        Assert.Equal("1", (await client.Admin.DescribeBrokerConfigAsync(-1, ["DefaultNumPartitions"], ct))["DefaultNumPartitions"].Value);
        (exitCode, output) = await SurgewaveCli.RunAsync(ct, [.. cli, "--set", "DefaultNumPartitions=0"]);
        Assert.Equal(1, exitCode);
        Assert.Contains("at least 1", output, StringComparison.Ordinal);
    }

    [Fact(Timeout = 120_000)]
    public async Task WithAcls_TheNativeProtocolChangesNoSetting()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await BrokerProcess.StartAsync(Path.Combine(_directory, "data"), ct, "--Surgewave:Security:AclEnabled=true");

        var (exitCode, output) = await SurgewaveCli.RunAsync(ct, "broker", "config", "alter", "--bootstrap-server", broker.BootstrapServers, "--set", "DefaultNumPartitions=4");

        Assert.Equal(1, exitCode);
        Assert.Contains("over gRPC, REST and the Kafka protocol only", output.ReplaceLineEndings(" "), StringComparison.Ordinal);
    }

    [Fact(Timeout = 120_000)]
    public async Task WhatCannotBeTakenOver_StopsTheBroker()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = BrokerProcess.Launch(Path.Combine(_directory, "data"), BrokerPorts.Reserve(),
            $"--Surgewave:Kafka:PropertiesFile={await WriteAsync("log.dirs=/a,/b\n", ct)}");

        Assert.NotEqual(0, await broker.WaitForExitAsync(ct));
        Assert.Contains("'log.dirs' names 2 directories", broker.Log, StringComparison.Ordinal);
    }

    [Fact(Timeout = 120_000)]
    public async Task TheCli_WritesTheSettingsAsJson()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("listeners=IN://:9092,OUT://:9094\nadvertised.listeners=IN://broker:9092,OUT://example.org:9094\n"
            + "listener.security.protocol.map=IN:PLAINTEXT,OUT:PLAINTEXT\nauto.create.topics.enable=false\nsuper.users=User:a;User:b\nnum.io.threads=8\n", ct);

        var (exitCode, output) = await SurgewaveCli.RunAsync(ct, "config", "from-kafka", file);

        Assert.True(exitCode == 0, output);
        Assert.Contains("ignored: num.io.threads", output, StringComparison.Ordinal);
        Assert.Contains("\"AutoCreateTopics\": false", output, StringComparison.Ordinal);
        using var json = System.Text.Json.JsonDocument.Parse(output[output.IndexOf('{', StringComparison.Ordinal)..(output.LastIndexOf('}') + 1)]);
        var section = json.RootElement.GetProperty("Surgewave");
        Assert.Equal(9092, section.GetProperty("Port").GetInt32());
        Assert.Equal("OUT", section.GetProperty("Listeners")[0].GetProperty("Name").GetString());
        Assert.Equal("User:b", section.GetProperty("Security").GetProperty("SuperUsers")[1].GetString());
    }

    private static async Task<Dictionary<string, ConfigEntryResult>> DescribeAsync(IAdminClient admin, ConfigResource resource)
        => (await admin.DescribeConfigsAsync([resource])).Single().Entries;

    private async Task<string> WriteAsync(string content, CancellationToken ct)
    {
        var path = Path.Combine(_directory, "server.properties");
        await File.WriteAllTextAsync(path, content, ct);
        return path;
    }
}
