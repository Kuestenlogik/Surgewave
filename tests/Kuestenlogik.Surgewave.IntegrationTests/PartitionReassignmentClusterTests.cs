using System.Buffers.Binary;
using System.Net.Sockets;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using ErrorCode = Kuestenlogik.Surgewave.Protocol.Kafka.ErrorCode;
using TopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// A partition moves to other brokers with what is in it (#249): AlterPartitionReassignments was accepted, and nothing
/// carried it out.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class PartitionReassignmentClusterTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 180_000)]
    public async Task APartitionMovesToAnotherBrokerWithItsRecords_AndEveryBrokerKnows()
    {
        const int records = 200;
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output);
        var tp = new TopicPartition { Topic = "moved", Partition = 0 };
        var bootstrap = string.Join(",", cluster.Brokers.Select(b => b.BootstrapServers));
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = tp.Topic, NumPartitions = 1, ReplicasAssignments = new() { [0] = [1, 2] } }]);

        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All }).Build();
        for (var i = 0; i < records; i++)
            producer.Produce(tp.Topic, new Message<Null, string> { Value = $"{i}" });
        producer.Flush(Bound);

        // Both brokers it was on are taken out, the leader among them.
        var controller = cluster.Brokers.Single(b => b.IsController);
        Assert.Equal(ErrorCode.None, await ReassignAsync(controller, tp, [3], ct));

        Assert.True(await cluster.Brokers.WaitForAsync(
                () => cluster.Brokers.All(b => b.ClusterState!.ReplicasOf(tp) is [3] && CoordinatorCluster.LeaderOf(b, tp.Topic, 0) == 3), Bound),
            "the partition did not move: " + string.Join("; ", cluster.Brokers.Select(b =>
                $"broker {b.BrokerId}: [{string.Join(",", b.ClusterState!.ReplicasOf(tp))}], isr [{string.Join(",", b.ClusterState!.GetIsrSnapshot(tp))}]")));

        // The producer goes on with the new leader, and the reader finds what was written before the move and after it.
        await producer.ProduceAsync(tp.Topic, new Message<Null, string> { Value = $"{records}" }, ct);
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "reads-the-moved",
        }).Build();
        consumer.Assign(new Confluent.Kafka.TopicPartitionOffset(tp.Topic, 0, Offset.Beginning));
        for (var i = 0; i <= records; i++)
        {
            var read = consumer.Consume(Bound);
            Assert.NotNull(read);
            Assert.Equal($"{i}", read.Message.Value);
        }

        // Another broker lists the moves too, and there are none left.
        var list = await AskAsync(cluster.Brokers.First(b => !b.IsController), new ListPartitionReassignmentsRequest
        {
            ApiKey = ApiKey.ListPartitionReassignments, ApiVersion = 0, CorrelationId = 2, ClientId = "test", TimeoutMs = 30_000,
        }, ct);
        Assert.Empty(ListPartitionReassignmentsResponse.ReadFrom(list, 0, 2).Topics);
    }

    [Fact(Timeout = 180_000)]
    public async Task ABrokerOfAClusterHasAHandlerForEveryApiItOffers_AndLeavesReassignmentsToTheController()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output);

        Assert.All(cluster.Brokers, broker => Assert.All(
            ProtocolVersions.Advertised, range => Assert.True(broker.HandlesKafkaApi(range.ApiKey), $"{range.ApiKey} has no handler")));

        var tp = new TopicPartition { Topic = "unknown", Partition = 0 };
        var other = cluster.Brokers.First(b => !b.IsController);
        Assert.Equal(ErrorCode.NotController, await ReassignAsync(other, tp, [1], ct));
        Assert.Equal(ErrorCode.UnknownTopicOrPartition, await ReassignAsync(cluster.Brokers.Single(b => b.IsController), tp, [1], ct));
    }

    // The error of the whole request, or else the partition's.
    private static async Task<ErrorCode> ReassignAsync(SurgewaveRuntime broker, TopicPartition tp, List<int> replicas, CancellationToken ct)
    {
        var reader = await AskAsync(broker, new AlterPartitionReassignmentsRequest
        {
            ApiKey = ApiKey.AlterPartitionReassignments,
            ApiVersion = 0,
            CorrelationId = 1,
            ClientId = "test",
            TimeoutMs = 30_000,
            Topics =
            [
                new AlterPartitionReassignmentsRequest.ReassignableTopic
                {
                    Name = tp.Topic,
                    Partitions = [new AlterPartitionReassignmentsRequest.ReassignablePartition { PartitionIndex = tp.Partition, Replicas = replicas }],
                },
            ],
        }, ct);
        var response = AlterPartitionReassignmentsResponse.ReadFrom(reader, 0, 1);
        return response.ErrorCode != ErrorCode.None
            ? response.ErrorCode
            : Assert.Single(Assert.Single(response.Responses).Partitions).ErrorCode;
    }

    /// <summary>Sends one request over a connection of its own; the reader stands behind the correlation id.</summary>
    private static async Task<KafkaProtocolReader> AskAsync(SurgewaveRuntime broker, KafkaRequest request, CancellationToken ct)
    {
        var writer = new KafkaProtocolWriter();
        request.WriteTo(writer);
        var body = writer.ToArray();
        var frame = new byte[4 + body.Length];
        BinaryPrimitives.WriteInt32BigEndian(frame, body.Length);
        body.CopyTo(frame, 4);

        using var client = new TcpClient();
        await client.ConnectAsync(broker.Host, broker.Port, ct);
        var stream = client.GetStream();
        await stream.WriteAsync(frame, ct);
        var size = new byte[4];
        await stream.ReadExactlyAsync(size, ct);
        var response = new byte[BinaryPrimitives.ReadInt32BigEndian(size)];
        await stream.ReadExactlyAsync(response, ct);
        return new KafkaProtocolReader(response[4..]);
    }
}
