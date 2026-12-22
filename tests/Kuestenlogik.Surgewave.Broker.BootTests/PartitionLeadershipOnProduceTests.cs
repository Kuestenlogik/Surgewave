using System.Buffers.Binary;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit;

using static Kuestenlogik.Surgewave.Broker.BootTests.KafkaWire;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The shipped broker refuses a produce (#227) and a fetch (#287) for a partition another broker leads:
/// NOT_LEADER_OR_FOLLOWER, as Kafka answers, so a client with stale metadata refreshes it. The embedded runtime had this check since #164; the shipped
/// broker never wired it and appended the records to a follower's copy, where nobody would read them.
/// </summary>
/// <remarks>
/// Two brokers of the shipped binary in one cluster. The requests are written by hand, because a Kafka client sends
/// them to the leader it knows from the metadata. A fetch was answered empty and without an error, on which a
/// consumer asks the same broker again with no end.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class PartitionLeadershipOnProduceTests
{
    private const short NotLeaderOrFollower = 6;

    [Fact(Timeout = 240_000)]
    public async Task AProduceAndAFetchForAPartitionAnotherBrokerLeadsAreRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        var dirs = new[] { NewDataDir(), NewDataDir() };
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}:127.0.0.1:{ports[i].Kafka}:{ports[i].Replication}"));
        var voters = string.Join(",", Enumerable.Range(0, 2).Select(i => $"{i + 1}@127.0.0.1:{ports[i].Replication}"));
        var topic = $"orders-{Guid.NewGuid():N}";

        try
        {
            var starting = Enumerable.Range(0, 2).Select(i => BrokerProcess.StartAsync(dirs[i], ports[i], ct,
                $"--Surgewave:BrokerId={i + 1}",
                $"--Surgewave:ClusterNodes={nodes}",
                $"--Surgewave:ControllerQuorumVoters={voters}")).ToArray();
            await using var first = await starting[0];
            await using var second = await starting[1];

            // Two partitions, one replica each: the assignment puts one on each broker.
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = first.BootstrapServers }).Build();
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 2, ReplicationFactor = 1 }]);
            var ledBySecond = await PartitionLedByAsync(first, topic, leader: 2, ct);

            var error = await ProduceAsync(first.KafkaPort, topic, ledBySecond, ct);

            Assert.True(error == NotLeaderOrFollower,
                $"broker 1 answered {error} for {topic}-{ledBySecond}, which broker 2 leads\n{first.Dump()}");

            var fetchError = await FetchAsync(first.KafkaPort, topic, ledBySecond, ct);

            Assert.True(fetchError == NotLeaderOrFollower,
                $"broker 1 answered a fetch with {fetchError} for {topic}-{ledBySecond}, which broker 2 leads\n{first.Dump()}");

            // And the leader itself answers it, once it has heard of the topic as well.
            await second.WaitForLineAsync($"Topic {topic} created with", ct);
            Assert.Equal(0, await FetchAsync(second.KafkaPort, topic, ledBySecond, ct));
        }
        finally
        {
            foreach (var dir in dirs)
                BrokerProcess.TryDelete(dir);
        }
    }

    private static string NewDataDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    // The partition the given broker leads, once broker 1 itself names leaders for the topic: a broker that does not
    // know the partition yet has no opinion on who leads it (#164), so asking any other broker would race it.
    private static async Task<int> PartitionLedByAsync(BrokerProcess broker, string topic, int leader, CancellationToken ct)
    {
        // The metadata log reaches the broker in its own time. Nothing tells a client when, but the broker says in
        // its log when it has applied the topic's creation, which carries the replicas and the leader of every
        // partition, and that is waited for: Metadata was asked every 200 ms until it named both leaders (#267).
        await broker.WaitForLineAsync($"Topic {topic} created with", ct);

        var leaders = (await MetadataAsync(broker.KafkaPort, topic, ct)).Leaders;
        Assert.True(leaders.Count == 2 && leaders.Values.All(l => l > 0),
            $"broker 1 applied the topic's creation and names [{string.Join(",", leaders.Select(kv => $"{kv.Key}->{kv.Value}"))}]\n{broker.Dump()}");
        return Assert.Single(leaders, kv => kv.Value == leader).Key;
    }

    /// <summary>One Produce v3 request with one record batch, sent to <paramref name="port"/>; its partition's error.</summary>
    private static async Task<short> ProduceAsync(int port, string topic, int partition, CancellationToken ct)
    {
        var body = new List<byte>();
        Int16(body, 0); // api key: Produce
        Int16(body, 3); // version
        Int32(body, 1); // correlation id
        String(body, "boot-test");
        Int16(body, -1); // transactional id: null
        Int16(body, 1); // acks
        Int32(body, 30_000); // timeout
        Int32(body, 1); // topics
        String(body, topic);
        Int32(body, 1); // partitions
        Int32(body, partition);
        var batch = RecordBatch();
        Int32(body, batch.Length);
        body.AddRange(batch);
        var response = await ExchangeAsync(port, body, ct);

        // correlation id, topics count, topic name, partitions count, partition index, error code
        var at = 4 + 4;
        at += 2 + BinaryPrimitives.ReadInt16BigEndian(response.AsSpan(at));
        at += 4 + 4;
        return BinaryPrimitives.ReadInt16BigEndian(response.AsSpan(at));
    }

    /// <summary>One Fetch v4 request for one partition from offset 0, sent to <paramref name="port"/>; its error.</summary>
    private static async Task<short> FetchAsync(int port, string topic, int partition, CancellationToken ct)
    {
        var body = new List<byte>();
        Int16(body, 1); // api key: Fetch
        Int16(body, 4); // version
        Int32(body, 2); // correlation id
        String(body, "boot-test");
        Int32(body, -1); // replica id: a consumer
        Int32(body, 0); // max wait
        Int32(body, 1); // min bytes
        Int32(body, 1024 * 1024); // max bytes
        body.Add(0); // isolation level: read uncommitted
        Int32(body, 1); // topics
        String(body, topic);
        Int32(body, 1); // partitions
        Int32(body, partition);
        Int64(body, 0); // fetch offset
        Int32(body, 1024 * 1024); // partition max bytes
        var response = await ExchangeAsync(port, body, ct);

        // correlation id, throttle time, topics count, topic name, partitions count, partition index, error code
        var at = 4 + 4 + 4;
        at += 2 + BinaryPrimitives.ReadInt16BigEndian(response.AsSpan(at));
        at += 4 + 4;
        return BinaryPrimitives.ReadInt16BigEndian(response.AsSpan(at));
    }

    // A record batch v2 with one record. The checksum is left zero: the leadership check comes before the append.
    private static byte[] RecordBatch()
    {
        var record = new List<byte> { 0, 0, 0, 1 }; // attributes, timestamp delta, offset delta, key length -1 (zigzag 1)
        var value = Encoding.UTF8.GetBytes("stale");
        record.Add((byte)(value.Length * 2)); // value length, zigzag
        record.AddRange(value);
        record.Add(0); // headers
        var records = new List<byte> { (byte)(record.Count * 2) }; // record length, zigzag
        records.AddRange(record);

        var afterLength = new List<byte>();
        Int32(afterLength, 0); // partition leader epoch
        afterLength.Add(2); // magic
        Int32(afterLength, 0); // crc
        Int16(afterLength, 0); // attributes
        Int32(afterLength, 0); // last offset delta
        Int64(afterLength, 0); // first timestamp
        Int64(afterLength, 0); // max timestamp
        Int64(afterLength, -1); // producer id
        Int16(afterLength, -1); // producer epoch
        Int32(afterLength, -1); // base sequence
        Int32(afterLength, 1); // records
        afterLength.AddRange(records);

        var batch = new List<byte>();
        Int64(batch, 0); // base offset
        Int32(batch, afterLength.Count);
        batch.AddRange(afterLength);
        return [.. batch];
    }
}
