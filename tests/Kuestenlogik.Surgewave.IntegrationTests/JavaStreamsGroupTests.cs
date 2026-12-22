using System.Globalization;
using System.Text.RegularExpressions;
using DotNet.Testcontainers.Containers;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Apache Kafka's own Streams application, a word count demo, with <c>group.protocol=streams</c> (KIP-1071, #192,
/// #239): the broker creates the changelog topic of its store, gives its tasks out, and goes on doing so from another
/// broker when the coordinator is stopped. The demo is the one with its store in memory: the image lacks what RocksDB
/// needs. Repartition topics are in <c>StreamsGroupCoordinatorTests</c>.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class JavaStreamsGroupTests(JavaClusterFixture fixture, ITestOutputHelper output) : IClassFixture<JavaClusterFixture>
{
    // The demo's own topics.
    private const string Input = "streams-plaintext-input";
    private const string Output = "streams-wordcount-processor-output";
    private const string Application = "word-count";
    private const string Changelog = Application + "-Counts-changelog";
    private const int Partitions = 4;
    private const int Lines = 40;

    [Fact(Timeout = 300_000)]
    public async Task TwoInstancesShareTheTasksAndOutliveTheirCoordinator()
    {
        var ct = TestContext.Current.CancellationToken;
        var cluster = fixture.ClusterOrSkip();
        var coordinator = cluster.CoordinatorOf(CoordinatorKind.Group, Application);
        var survivor = cluster.Running.First(b => b != coordinator);
        foreach (var (topic, partitions) in new[] { (Input, Partitions), (Output, 1) })
        {
            await RunOkAsync(
                $"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --partitions {partitions} --replication-factor 3", survivor);
        }

        var bootstrap = string.Join(',', cluster.Running.Select(b => b.BootstrapServers));
        var instances = new[] { "one", "two" }.Select(name => StartAsync(name, bootstrap, survivor, ct)).ToArray();

        Assert.True(await ClientDrive.UntilAsync(
                async () => await TasksPerMemberAsync(survivor) is { Count: 2 } tasks && tasks.All(t => t == Partitions / 2),
                TimeSpan.FromSeconds(90)),
            $"the two instances did not share the {Partitions} tasks: {string.Join(", ", await TasksPerMemberAsync(survivor))}{await LogsAsync(survivor)}");

        await ProduceAsync(survivor);
        Assert.True(await ClientDrive.UntilAsync(async () => await CountOfAsync("surge", survivor) == Lines, TimeSpan.FromSeconds(60)),
            $"the words were counted {await CountOfAsync("surge", survivor)} times instead of {Lines}{await LogsAsync(survivor)}");

        await cluster.StopAsync(coordinator);
        await ProduceAsync(survivor);
        Assert.True(await ClientDrive.UntilAsync(async () => await CountOfAsync("surge", survivor) == 2 * Lines, TimeSpan.FromSeconds(90)),
            $"after its coordinator stopped the application counted {await CountOfAsync("surge", survivor)} instead of {2 * Lines}{await LogsAsync(survivor)}");

        await RunOkAsync("pkill -f '[W]ordCountProcessorDemo'", survivor);
        foreach (var instance in await Task.WhenAll(instances))
            output.WriteLine($"an instance ended with {instance.ExitCode}");
    }

    private Task<ExecResult> StartAsync(string name, string bootstrap, SurgewaveRuntime broker, CancellationToken cancellationToken) => fixture.RunAsync(
        $"mkdir -p /tmp/{name} && printf '%s\\n' application.id={Application} bootstrap.servers={bootstrap} group.protocol=streams " +
        $"processing.guarantee=exactly_once_v2 replication.factor=3 state.dir=/tmp/{name}/state > /tmp/{name}/app.properties && " +
        $"timeout 280 kafka-run-class.sh org.apache.kafka.streams.examples.wordcount.WordCountProcessorDemo /tmp/{name}/app.properties > /tmp/{name}/log 2>&1",
        broker, cancellationToken);

    // Keyed by number, so the lines spread over the partitions; each has the word once.
    private Task<ExecResult> ProduceAsync(SurgewaveRuntime broker) => RunOkAsync(
        $"seq 1 {Lines} | sed 's/.*/&:surge wave&/' | kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic {Input} " +
        "--property parse.key=true --property key.separator=:", broker);

    // Each task counts the words of its partition, and its store's changelog has every count: the last ones, added up.
    private async Task<long> CountOfAsync(string word, SurgewaveRuntime broker)
    {
        var read = await fixture.RunAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {Changelog} --from-beginning --isolation-level read_committed --timeout-ms 5000 " +
            "--property print.partition=true --property print.key=true --property value.deserializer=org.apache.kafka.common.serialization.IntegerDeserializer",
            broker, TestContext.Current.CancellationToken);
        return read.Stdout.Split('\n').Select(line => line.Trim().Split('\t')).Where(line => line.Length == 3 && line[1] == word)
            .GroupBy(line => line[0], line => long.Parse(line[2], CultureInfo.InvariantCulture)).Sum(partition => partition.Last());
    }

    // How many active tasks each member has, as Kafka's own tool tells.
    private async Task<List<int>> TasksPerMemberAsync(SurgewaveRuntime broker)
    {
        var described = await fixture.RunAsync(
            $"kafka-streams-groups.sh --bootstrap-server $BOOTSTRAP --describe --members --group {Application}", broker, TestContext.Current.CancellationToken);
        output.WriteLine(described.Stdout + described.Stderr);
        // ... ACTIVE: 0:[0,1]; 1:[2,3];
        return [.. described.Stdout.Split('\n').Where(line => line.StartsWith(Application, StringComparison.Ordinal))
            .Select(line => Regex.Matches(line, @"\[([\d,]*)\]").Sum(tasks => tasks.Groups[1].Value.Split(',', StringSplitOptions.RemoveEmptyEntries).Length))];
    }

    private async Task<string> LogsAsync(SurgewaveRuntime broker)
        => "\n" + (await fixture.RunAsync("tail -n 40 /tmp/one/log /tmp/two/log", broker, TestContext.Current.CancellationToken)).Stdout;

    private async Task<ExecResult> RunOkAsync(string command, SurgewaveRuntime broker)
    {
        var result = await fixture.RunAsync(command, broker, TestContext.Current.CancellationToken);
        Assert.True(result.ExitCode == 0, $"`{command}` exited with {result.ExitCode}:\n{result.Stdout}\n{result.Stderr}");
        return result;
    }
}
