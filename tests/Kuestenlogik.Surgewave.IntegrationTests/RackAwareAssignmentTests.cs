using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Confluent consumers in three zones, on a cluster of three brokers in the same zones: with the rack-aware assignor
/// each reads only from the leaders in its own (#132).
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class RackAwareAssignmentTests(ITestOutputHelper output)
{
    private const int Partitions = 12;

    // The consumers join in another order than the brokers' ids, so no other assignor gets it right by chance.
    private static readonly string[] ConsumerZones = ["zone-3", "zone-1", "zone-2"];

    [Fact]
    public async Task RackAwareGroup_ReadsFromTheLeadersInItsOwnZone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await CoordinatorCluster.StartAsync(
            output, configure: (builder, brokerId) => builder.WithRack($"zone-{brokerId}"));
        var bootstrap = string.Join(",", cluster.Brokers.Select(b => $"127.0.0.1:{b.Port}"));

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        // Each broker leads four of the twelve, in no order that follows from the partition's number.
        await admin.CreateTopicsAsync(
        [
            new TopicSpecification
            {
                Name = "zones",
                NumPartitions = Partitions,
                ReplicasAssignments = Enumerable.Range(0, Partitions).ToDictionary(
                    p => p, p => new List<int> { LeaderOf(p), (LeaderOf(p) % 3) + 1, ((LeaderOf(p) + 1) % 3) + 1 }),
            },
        ]);

        var acrossByRange = await CountReadAcrossZonesAsync(bootstrap, "range", ct);
        var acrossByRack = await CountReadAcrossZonesAsync(bootstrap, "rack-aware", ct);
        output.WriteLine($"partitions read across zones: range {acrossByRange}, rack-aware {acrossByRack} of {Partitions}");

        Assert.Equal(0, acrossByRack);
        Assert.True(acrossByRange > 0, "the topic is laid out so that range crosses zones");
    }

    private static int LeaderOf(int partition) => ((partition + (partition / 3)) % 3) + 1;

    private static async Task<int> CountReadAcrossZonesAsync(string bootstrap, string assignor, CancellationToken ct)
    {
        var consumers = ConsumerZones.Select(zone =>
        {
            var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
            {
                BootstrapServers = bootstrap,
                GroupId = $"zones-{assignor}",
                GroupProtocol = GroupProtocol.Consumer,
                GroupRemoteAssignor = assignor,
                ClientRack = zone,
                EnableAutoCommit = false,
            }).Build();
            consumer.Subscribe("zones");
            return (Zone: zone, Consumer: consumer);
        }).ToList();
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            deadline.CancelAfter(TimeSpan.FromSeconds(60));
            while (consumers.Any(c => c.Consumer.Assignment.Count != Partitions / consumers.Count))
            {
                deadline.Token.ThrowIfCancellationRequested();
                foreach (var (_, consumer) in consumers)
                    await Task.Run(() => consumer.Consume(TimeSpan.FromMilliseconds(50)), ct);
            }

            Assert.Equal(Partitions, consumers.SelectMany(c => c.Consumer.Assignment).Distinct().Count());
            return consumers.Sum(c => c.Consumer.Assignment.Count(tp => $"zone-{LeaderOf(tp.Partition.Value)}" != c.Zone));
        }
        finally
        {
            foreach (var (_, consumer) in consumers)
            {
                consumer.CloseWithinBound();
                consumer.Dispose();
            }
        }
    }
}
