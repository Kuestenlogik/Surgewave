using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A native client that knows one broker of a cluster produces to, reads from and commits for the partitions and the
/// groups of all of them (#282).
/// </summary>
[Trait("Category", "Integration")]
public sealed class NativeClientInAClusterTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 240_000)]
    public async Task AClientOfOneBrokerReachesThePartitionsAndGroupsOfBoth()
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
                $"--Surgewave:ControllerQuorumVoters={voters}")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];

            // Either broker hosts one partition only, so each knows the topic and has no replica of the other's.
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = first.BootstrapServers }).Build();
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = "orders", NumPartitions = 2, ReplicasAssignments = new() { [0] = [1], [1] = [2] } },
            ]);
            foreach (var broker in new[] { first, second })
            {
                Assert.True(await ClientDrive.UntilAsync(
                    async () => (await KafkaWire.MetadataAsync(broker.KafkaPort, "orders", ct)).Leaders.Count == 2, Bound, ct), broker.Dump());
            }

            foreach (var broker in new[] { first, second })
            {
                await using var client = new SurgewaveNativeClient("127.0.0.1", broker.KafkaPort);
                await client.ConnectAsync(ct);

                foreach (var partition in new[] { 0, 1 })
                {
                    var value = $"{broker.KafkaPort}-{partition}";
                    var offset = await client.Messaging.SendAsync("orders", partition, null, Encoding.UTF8.GetBytes(value), ct);
                    var read = await client.Messaging.ReceiveAsync("orders", partition, offset, cancellationToken: ct);
                    Assert.Equal(value, Encoding.UTF8.GetString(Assert.Single(read.Messages).Value));
                    Assert.Equal(offset + 1, await client.Messaging.GetLatestOffsetAsync("orders", partition, ct));
                }

                // Enough groups that either broker coordinates some of them.
                foreach (var group in Enumerable.Range(0, 12).Select(i => $"group-{broker.KafkaPort}-{i}"))
                {
                    await client.Groups.CommitOffsetAsync(group, "", 0, "orders", 1, 1, ct);
                    Assert.Equal(1, await client.Groups.FetchOffsetAsync(group, "orders", 1, ct));
                }
            }
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }
}
