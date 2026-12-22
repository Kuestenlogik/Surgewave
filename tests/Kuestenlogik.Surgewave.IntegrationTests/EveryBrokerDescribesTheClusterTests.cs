using System.Text;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Every embedded broker of a cluster tells the same about a topic, whether it holds a replica of it or not (#299).
/// </summary>
/// <remarks>
/// A topic of three partitions with one replica each: every broker leads one of them and has no copy of the others.
/// The native topic list and metadata left out what the asked broker held no replica of, and the offsets of a
/// described partition were 0 where it had no copy.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class EveryBrokerDescribesTheClusterTests(ITestOutputHelper output)
{
    [Fact(Timeout = 180_000)]
    public async Task ATopicIsListedAndDescribedWithItsLeadersOffsetsByEveryBroker()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(output);
        var spread = $"spread-{Guid.NewGuid():N}";
        var single = $"single-{Guid.NewGuid():N}";
        await using (var client = await ConnectAsync(cluster.Brokers[0], ct))
        {
            await client.Topics.CreateAsync(spread, 3, 1, cancellationToken: ct);
            await client.Topics.CreateAsync(single, 1, 1, cancellationToken: ct);
        }

        // Every broker knows both topics with their leaders before anything is asked.
        foreach (var broker in cluster.Brokers)
            await LeadersAsync(broker, [(spread, 3), (single, 1)], ct);
        var leaders = await LeadersAsync(cluster.Brokers[0], [(spread, 3)], ct);
        Assert.Equal([1, 2, 3], leaders.Values.Order());

        // As many records as the partition's number and one more, at the partition's leader.
        foreach (var (partition, leader) in leaders)
        {
            await using var client = await ConnectAsync(cluster.Brokers.Single(b => b.BrokerId == leader), ct);
            for (var i = 0; i <= partition; i++)
                await client.Messaging.SendAsync(spread, partition, null, Encoding.UTF8.GetBytes($"v{i}"), ct);
        }

        foreach (var broker in cluster.Brokers)
        {
            await using var client = await ConnectAsync(broker, ct);

            var listed = await client.Topics.ListAsync(ct);
            Assert.Contains(spread, listed.Select(t => t.Name));
            Assert.Contains(single, listed.Select(t => t.Name));

            var described = await client.Topics.DescribeAsync(spread, ct);
            Assert.Equal(leaders, described.Partitions.ToDictionary(p => p.PartitionId, p => p.Leader));
            Assert.Equal([1L, 2L, 3L], described.Partitions.OrderBy(p => p.PartitionId).Select(p => p.HighWatermark));

            // A topic one broker holds: its configuration is known to all.
            await client.Topics.DescribeConfigAsync(single, ct);

            var (brokers, partitions) = await NativeMetadataAsync(broker, spread, ct);
            Assert.Equal([1, 2, 3], brokers.Order());
            Assert.Equal(leaders, partitions);
        }

        // A leader that is gone is left out of the answer, which does not wait for it longer than its bound.
        var stopped = cluster.Brokers.Last(b => !b.IsController);
        await cluster.StopAtOnceAsync(stopped);
        var asked = cluster.Running.First();
        await using var remaining = await ConnectAsync(asked, ct);
        var afterwards = await remaining.Topics.DescribeAsync(spread, ct).WaitAsync(TimeSpan.FromSeconds(30), ct);
        var alive = leaders.Where(l => l.Value != stopped.BrokerId).Select(l => l.Key).ToList();
        Assert.All(
            afterwards.Partitions.Where(p => alive.Contains(p.PartitionId)),
            p => Assert.Equal(p.PartitionId + 1L, p.HighWatermark));
    }

    private static async Task<SurgewaveNativeClient> ConnectAsync(SurgewaveRuntime broker, CancellationToken ct)
    {
        var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        return client;
    }

    // The leaders of the topics' partitions as the broker's cluster state names them, once it names one for each.
    private static async Task<Dictionary<int, int>> LeadersAsync(
        SurgewaveRuntime broker, (string Topic, int Partitions)[] topics, CancellationToken ct)
    {
        var state = broker.ClusterState!;
        while (true)
        {
            var changed = state.PartitionsChanged;
            var known = topics.SelectMany(t => Enumerable.Range(0, t.Partitions).Select(p => (
                    Partition: p,
                    Leader: state.GetPartitionState(new Core.Models.TopicPartition { Topic = t.Topic, Partition = p })?.LeaderBrokerId ?? -1)))
                .ToList();
            if (known.TrueForAll(k => k.Leader > 0))
                return known.Take(topics[0].Partitions).ToDictionary(k => k.Partition, k => k.Leader);
            await changed.WaitAsync(TimeSpan.FromSeconds(60), ct);
        }
    }

    // The client has no call for the native Metadata request, so it is sent and read here.
    private static async Task<(List<int> Brokers, Dictionary<int, int> Leaders)> NativeMetadataAsync(
        SurgewaveRuntime broker, string topic, CancellationToken ct)
    {
        await using var transport = new TcpTransport(
            new TransportOptions { Host = "127.0.0.1", Port = broker.Port, EnableCompression = false });
        await transport.ConnectAsync(ct);
        var (header, payload) = await transport.SendRequestAsync(SurgewaveOpCode.GetMetadata, Request(topic), compress: false, ct);
        Assert.Equal(SurgewaveErrorCode.None, header.ErrorCode);
        return Read(payload.Span, topic);
    }

    private static byte[] Request(string topic)
    {
        var buffer = new byte[topic.Length * 3 + 8];
        var writer = new SurgewavePayloadWriter(buffer);
        writer.WriteInt16(1);
        writer.WriteString(topic);
        return buffer[..writer.Position];
    }

    private static (List<int>, Dictionary<int, int>) Read(ReadOnlySpan<byte> payload, string topic)
    {
        var reader = new SurgewavePayloadReader(payload);
        var brokers = new List<int>();
        var brokerCount = reader.ReadInt16();
        for (var i = 0; i < brokerCount; i++)
        {
            brokers.Add(reader.ReadInt32());
            Assert.Equal("127.0.0.1", reader.ReadString());
            Assert.True(reader.ReadInt32() > 0);
        }

        Assert.Equal(1, reader.ReadInt16());
        Assert.Equal(0, reader.ReadInt16());
        Assert.Equal(topic, reader.ReadString());
        var leaders = new Dictionary<int, int>();
        var partitions = reader.ReadInt32();
        for (var i = 0; i < partitions; i++)
        {
            Assert.Equal(0, reader.ReadInt16());
            var partition = reader.ReadInt32();
            leaders.Add(partition, reader.ReadInt32());
        }
        return (brokers, leaders);
    }
}
