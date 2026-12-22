using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A running cluster gets more brokers the way a deployment gives it some (#274): the new ones are told every broker
/// and the voters there were at first, the old ones restart one at a time with the longer list of brokers, and the new
/// ones get a vote with a request. The voters of the configuration stay as they were; a deployment that names the new
/// brokers in them as well has two sets with majorities that share no broker.
/// </summary>
[Trait("Category", "Integration")]
public sealed class ClusterGrowsTests
{
    [Theory(Timeout = 300_000)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task NewBrokersJoinHoldReplicasAndGetAVote(int before)
    {
        var ct = TestContext.Current.CancellationToken;
        var after = before + 2;
        var dirs = Enumerable.Range(0, after).Select(_ => Directory.CreateTempSubdirectory("surgewave-boottest-").FullName).ToArray();
        var ports = Enumerable.Range(0, after).Select(_ => BrokerPorts.Reserve()).ToArray();
        var brokers = new BrokerProcess?[after];
        var voters = string.Join(",", Enumerable.Range(0, before).Select(i => $"{i}@127.0.0.1:{ports[i].Replication}"));

        BrokerProcess Launch(int id, int brokersOfTheCluster)
        {
            // As the chart: a broker alone is told of no cluster.
            string[] cluster = brokersOfTheCluster == 1 ? [] :
            [
                "--Surgewave:ClusterNodes=" + string.Join(",", Enumerable.Range(0, brokersOfTheCluster)
                    .Select(i => $"{i}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}")),
                $"--Surgewave:ControllerQuorumVoters={voters}",
            ];
            return brokers[id] = BrokerProcess.Launch(dirs[id], ports[id],
                [$"--Surgewave:BrokerId={id}", "--Surgewave:Connect:Enabled=false", "--Surgewave:AutoCreateTopics=false", .. cluster]);
        }

        try
        {
            for (var id = 0; id < before; id++)
                Launch(id, before);
            foreach (var broker in brokers[..before])
                await broker!.WaitUntilReadyAsync(ct);
            await ProduceAsync(brokers[0]!, "old", (short)before, ct);

            for (var id = before; id < after; id++)
                Launch(id, after);
            for (var id = before - 1; id >= 0; id--)
            {
                await brokers[id]!.DisposeAsync();
                await Launch(id, after).WaitUntilReadyAsync(ct);
            }
            foreach (var broker in brokers)
                await broker!.WaitUntilReadyAsync(ct);

            using var http = new HttpClient();
            for (var id = before; id < after; id++)
            {
                using var added = await http.PostAsJsonAsync(
                    new Uri($"http://127.0.0.1:{brokers[0]!.RestPort}/v3/quorum/voters"), new { nodeId = id }, ct);
                var answer = await added.Content.ReadAsStringAsync(ct);
                Assert.True(added.IsSuccessStatusCode && answer.Contains("\"errorCode\":\"NONE\"", StringComparison.Ordinal),
                    $"adding broker {id} as a voter: {(int)added.StatusCode} {answer}\n{Logs()}");
            }

            using (var quorum = JsonDocument.Parse(await http.GetStringAsync(new Uri($"http://127.0.0.1:{brokers[after - 1]!.RestPort}/v3/quorum"), ct)))
            {
                Assert.Equal(Enumerable.Range(0, after), quorum.RootElement.GetProperty("voters").EnumerateArray()
                    .Select(v => v.TryGetProperty("nodeId", out var id) ? id.GetInt32() : 0).Order());
            }

            // A replica on every broker, and what was written before.
            await ProduceAsync(brokers[^1]!, "new", (short)after, ct);
            Assert.Equal("old", Read(brokers[^1]!, "old", ct));
        }
        finally
        {
            foreach (var broker in brokers)
            {
                if (broker is not null)
                    await broker.DisposeAsync();
            }
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }

        string Logs() => string.Join("\n", brokers.Select((b, i) => string.Create(CultureInfo.InvariantCulture, $"--- broker {i} ---\n{b?.Log}")));
    }

    private static async Task ProduceAsync(BrokerProcess broker, string topic, short replicas, CancellationToken ct)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
        Assert.True(await ClientDrive.UntilAsync(async () =>
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = replicas }]);
                return true;
            }
            catch (CreateTopicsException ex) when (ex.Results[0].Error.Code == ErrorCode.InvalidReplicationFactor)
            {
                return false; // the controller has not unfenced the last of the brokers yet
            }
        }, TimeSpan.FromSeconds(60), ct), $"topic {topic} with {replicas} replicas was not created\n{broker.Dump()}");
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = broker.BootstrapServers, Acks = Acks.All }).Build();
        await producer.ProduceAsync(topic, new Message<Null, string> { Value = topic }, ct);
    }

    private static string? Read(BrokerProcess broker, string topic, CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = broker.BootstrapServers,
            GroupId = "reader",
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        return consumer.Consume(TimeSpan.FromSeconds(60))?.Message.Value;
    }
}
