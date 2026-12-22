using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// What the shipped broker writes itself is read from the leader of its partition in a cluster (#233): a dead letter
/// of one broker whose dead letter topic another leads, and the buckets of either broker.
/// </summary>
[Trait("Category", "Integration")]
public sealed class InternalTopicsInAClusterTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 240_000)]
    public async Task ADeadLetterAndTheEntriesOfABucketAreReadFromTheirLeaders()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = Enumerable.Range(0, 2).Select(_ => Directory.CreateTempSubdirectory("surgewave-boottest-").FullName).ToArray();
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));

        try
        {
            var starting = Enumerable.Range(0, 2).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}",
                "--Surgewave:BrokerDlq:Enabled=true",
                "--Surgewave:BrokerDlq:MaxRetries=0")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];

            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = first.BootstrapServers }).Build();
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = "orders", NumPartitions = 1, ReplicasAssignments = new() { [0] = [1] } },
                new TopicSpecification { Name = "orders.DLQ", NumPartitions = 1, ReplicasAssignments = new() { [0] = [2] } },
            ]);
            await using (var client = new SurgewaveNativeClient("127.0.0.1", first.KafkaPort))
            {
                await client.ConnectAsync(ct);
                await client.Messaging.SendAsync("orders", 0, null, "poison"u8.ToArray(), ct);

                // The topics are created at the controller, and this broker hears of them from the metadata log: a
                // message it has no DLQ for yet stays with the consumer, which nacks it again.
                Assert.True(await ClientDrive.UntilAsync(
                    async () => (await client.Messaging.NackAsync("orders", 0, 0, cancellationToken: ct)).RoutedToDlq, Bound, ct), first.Dump());
            }

            Assert.Equal("poison", Encoding.UTF8.GetString(ReadFirst(first, "orders.DLQ").Value));

            // A bucket is served by the broker it was created on, which leads its topic: one of the two would lead
            // both otherwise, or each the other's.
            using var http = new HttpClient();
            foreach (var (broker, id) in new[] { (first, 1), (second, 2), (first, 1), (second, 2) }.Select((b, i) => (b.Item1, $"of-{b.Item2}-{i}")))
            {
                var buckets = new Uri($"http://127.0.0.1:{broker.RestPort}/api/kv/buckets/");
                using var created = await http.PostAsJsonAsync(buckets, new { name = id }, ct);
                Assert.True(created.IsSuccessStatusCode, broker.Dump());
                using var put = await http.PutAsync(new Uri(buckets, $"{id}/keys/color"), new ByteArrayContent("blue"u8.ToArray()), ct);
                Assert.True(put.IsSuccessStatusCode, broker.Dump());

                Assert.Equal("color", Encoding.UTF8.GetString(ReadFirst(first, $"_kv_{id}").Key));
                Assert.Equal(id.StartsWith("of-1", StringComparison.Ordinal) ? 1 : 2,
                    (await KafkaWire.MetadataAsync(first.KafkaPort, $"_kv_{id}", ct)).Leaders[0]);
            }
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    // A Kafka client asks the leader the metadata name.
    private static Message<byte[], byte[]> ReadFirst(BrokerProcess broker, string topic)
    {
        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = broker.BootstrapServers,
            GroupId = "readers",
            EnableAutoCommit = false,
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var record = consumer.Consume(Bound);
        Assert.True(record is not null, $"nothing in {topic}\n{broker.Dump()}");
        return record!.Message;
    }
}
