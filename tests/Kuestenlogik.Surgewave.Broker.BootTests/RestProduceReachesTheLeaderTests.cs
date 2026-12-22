using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A record a client hands the shipped broker as a payload reaches the leader of its partition, whichever broker of
/// the cluster is asked (#335), and the topic its first record creates is the cluster's.
/// </summary>
/// <remarks>
/// <c>/admin/messages</c> appended to the copy of the broker that was asked: a record on a follower, which no
/// consumer reads. MQTT, AMQP, WebSocket, gRPC and GraphQL produce the same way as this path.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class RestProduceReachesTheLeaderTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 240_000)]
    public async Task ARecordForEitherBrokersPartitionIsReadFromItsLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 2).Select(_ => Directory.CreateTempSubdirectory("surgewave-boottest-").FullName).ToArray();
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        var topic = $"orders-{Guid.NewGuid():N}";

        try
        {
            var starting = Enumerable.Range(0, 2).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}",
                "--Surgewave:AutoCreateTopics=true",
                "--Surgewave:DefaultNumPartitions=2")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];

            // The topic is created by its first record, two partitions of one replica: one on each broker. Each broker
            // is asked for both partitions, once it knows them.
            using var client = new HttpClient();
            Assert.Equal((0, 0L), await ProduceAsync(client, first, topic, partition: 0, "created", ct));
            await second.WaitForLineAsync($"Topic {topic} created with", ct);
            Assert.Equal((1, 0L), await ProduceAsync(client, first, topic, partition: 1, "from-first", ct));
            Assert.Equal((0, 1L), await ProduceAsync(client, second, topic, partition: 0, "from-second", ct));
            Assert.Equal((1, 1L), await ProduceAsync(client, second, topic, partition: 1, "from-second", ct));

            // A Kafka client asks the leader the metadata name.
            using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
            {
                BootstrapServers = first.BootstrapServers,
                GroupId = "readers",
                EnableAutoCommit = false,
            }).Build();
            consumer.Assign(Enumerable.Range(0, 2).Select(p => new TopicPartitionOffset(topic, p, Offset.Beginning)));
            var read = new List<(int Partition, long Offset, string Value)>();
            while (read.Count < 4)
            {
                var record = consumer.Consume(Bound);
                Assert.True(record is not null, $"read only [{string.Join(", ", read)}]\n{first.Dump()}\n{second.Dump()}");
                read.Add((record!.Partition.Value, record.Offset.Value, record.Message.Value));
            }

            Assert.Equal([(0, 0L, "created"), (0, 1, "from-second"), (1, 0, "from-first"), (1, 1, "from-second")], read.Order());
            // One of the two brokers led neither of the partitions it was asked for alone.
            Assert.Equal(2, (await KafkaWire.MetadataAsync(first.KafkaPort, topic, ct)).Leaders.Values.Distinct().Count());
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static async Task<(int Partition, long Offset)> ProduceAsync(
        HttpClient client, BrokerProcess broker, string topic, int partition, string value, CancellationToken ct)
    {
        using var response = await client.PostAsJsonAsync(
            new Uri($"http://127.0.0.1:{broker.RestPort}/admin/messages/{topic}"), new { partition, value }, ct);
        var body = await response.Content.ReadAsStringAsync(ct);
        Assert.True(response.IsSuccessStatusCode, $"{topic}-{partition} was answered {(int)response.StatusCode}: {body}\n{broker.Dump()}");
        using var result = JsonDocument.Parse(body);
        return (result.RootElement.GetProperty("partition").GetInt32(), result.RootElement.GetProperty("offset").GetInt64());
    }
}
