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

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// A topic deleted from a cluster is gone from every broker, whichever one was asked: the deletion took effect on that
/// broker alone, and the others kept the topic and its data.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class TopicDeletionClusterTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Fact(Timeout = 180_000)]
    public async Task ADeletedTopicIsGoneFromEveryBroker_AndItsNameIsFree()
    {
        const string topic = "deleted";
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output);
        var other = cluster.Brokers.First(b => !b.IsController);
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = other.BootstrapServers }).Build();
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = other.BootstrapServers, Acks = Acks.All }).Build();

        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 3, ReplicationFactor = 3 }]);
        for (var p = 0; p < 3; p++)
            await producer.ProduceAsync(new Confluent.Kafka.TopicPartition(topic, p), new Message<Null, string> { Value = "old" }, ct);

        // By a broker that is not the controller, over the native protocol.
        await using (var native = new Kuestenlogik.Surgewave.Client.Native.SurgewaveNativeClient(other.Host, other.Port))
        {
            await native.ConnectAsync(ct);
            await native.Topics.DeleteAsync(topic, ct);
        }
        await GoneAsync(cluster, topic);

        // The name is free, and what is created under it is empty. Deleted by its id this time.
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 3 }]);
        var written = await producer.ProduceAsync(new Confluent.Kafka.TopicPartition(topic, 0), new Message<Null, string> { Value = "new" }, ct);
        Assert.Equal(0, written.Offset.Value);

        // The client had the topic created by the controller; this broker is asked once it knows it.
        Assert.True(await cluster.Brokers.WaitForAsync(() => other.ClusterState!.GetTopic(topic) is not null, Bound));
        var id = other.ClusterState!.GetTopic(topic)!.TopicId;
        Assert.Equal((topic, id, ErrorCode.None), await DeleteByIdAsync(other, id, ct));
        await GoneAsync(cluster, topic);
        Assert.Equal((null, id, ErrorCode.UnknownTopicId), await DeleteByIdAsync(other, id, ct));
    }

    private static async Task GoneAsync(CoordinatorCluster cluster, string topic)
        => Assert.True(
            await cluster.Brokers.WaitForAsync(
                () => cluster.Brokers.All(b => b.ClusterState!.GetTopic(topic) is null && b.LogManager.GetTopicPartitions(topic).Count == 0), Bound),
            "the topic is still there: " + string.Join("; ", cluster.Brokers.Select(b =>
                $"broker {b.BrokerId}: in the cluster {b.ClusterState!.GetTopic(topic) is not null}, here [{string.Join(",", b.LogManager.GetTopicPartitions(topic))}]")));

    // Kafka's clients name a topic to delete by its id from version 6 on; librdkafka has no call for it.
    private static async Task<(string? Name, Guid Id, ErrorCode Error)> DeleteByIdAsync(SurgewaveRuntime broker, Guid id, CancellationToken ct)
    {
        var writer = new KafkaProtocolWriter();
        new DeleteTopicsRequest
        {
            ApiKey = ApiKey.DeleteTopics, ApiVersion = 6, CorrelationId = 1, ClientId = "test", TimeoutMs = 30_000,
            Topics = [new DeleteTopicsRequest.TopicState(null, id)],
        }.WriteTo(writer);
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

        var reader = new KafkaProtocolReader(response[4..]);
        reader.ReadVarInt(); // tagged fields of the header
        reader.ReadInt32(); // throttle time
        Assert.Equal(1, reader.ReadVarInt() - 1);
        return (reader.ReadCompactString(), reader.ReadUuid(), (ErrorCode)reader.ReadInt16());
    }
}
