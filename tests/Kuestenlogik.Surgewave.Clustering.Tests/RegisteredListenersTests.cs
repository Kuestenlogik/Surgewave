using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The further client listeners of a broker as the cluster knows them (#273): registered with the broker, in the
/// metadata log and its snapshot, and told to a client by the name of the listener it came in on.
/// </summary>
public sealed class RegisteredListenersTests
{
    private static readonly ListenerSpec External = new("EXTERNAL", "broker-1.example.com", 31001, 0);

    [Fact]
    public void ARegistrationsFurtherListenersAreThoseBesideItsOwnAndTheReplicationListener()
    {
        var endpoints = ClusterMembershipService.ResolveEndpoints(new BrokerRegistrationInput(
            1, "", Guid.NewGuid(),
            [new("PLAINTEXT", "10.0.0.1", 9092, 0), new("REPLICATION", "10.0.0.1", 10092, 0), External],
            Features: [], Rack: null, PreviousBrokerEpoch: -1));

        Assert.Equal(("10.0.0.1", 9092, (int?)10092), (endpoints.Host, endpoints.Port, endpoints.ReplicationPort));
        Assert.Equal([External], endpoints.Listeners);
    }

    [Fact]
    public void ABrokerIsReachedAtTheListenerTheClientCameInOn_OrAtItsOwnWhereItHasNone()
    {
        var state = new ClusterState();
        state.AddBroker(new BrokerNode { BrokerId = 1, Host = "10.0.0.1", Port = 9092, Listeners = [External] });
        state.AddBroker(new BrokerNode { BrokerId = 2, Host = "10.0.0.2", Port = 9092 });
        var leadership = new ClusterStatePartitionLeadership(state, localBrokerId: 1);

        Assert.Equal(("broker-1.example.com", 31001), At(1, "EXTERNAL"));
        Assert.Equal(("broker-1.example.com", 31001), At(1, "external"));
        Assert.Equal(("10.0.0.1", 9092), At(1, null));
        Assert.Equal(("10.0.0.2", 9092), At(2, "EXTERNAL"));
        Assert.Null(leadership.EndpointOf(3, "EXTERNAL"));

        (string, int) At(int broker, string? listener)
        {
            var endpoint = leadership.EndpointOf(broker, listener)!.Value;
            return (endpoint.Host, endpoint.Port);
        }
    }

    [Fact]
    public void TheMetadataLogKeepsThem_AndReadsAnEntryAndASnapshotWrittenBeforeThereWereAny()
    {
        var entry = JsonSerializer.Deserialize(
            JsonSerializer.SerializeToUtf8Bytes(
                new BrokerRegisteredCommand(1, "10.0.0.1", 9092, null, Listeners: [External]),
                ClusteringJsonContext.Default.BrokerRegisteredCommand),
            ClusteringJsonContext.Default.BrokerRegisteredCommand)!;
        Assert.Equal([External], entry.Listeners!);

        var node = JsonSerializer.Deserialize(
            JsonSerializer.SerializeToUtf8Bytes(
                new BrokerNode { BrokerId = 1, Host = "10.0.0.1", Port = 9092, Listeners = [External] },
                ClusteringJsonContext.Default.BrokerNode),
            ClusteringJsonContext.Default.BrokerNode)!;
        Assert.Equal([External], node.Listeners);

        Assert.Null(JsonSerializer.Deserialize(
            """{"brokerId":1,"host":"h","port":9092}""", ClusteringJsonContext.Default.BrokerRegisteredCommand)!.Listeners);
        Assert.Empty(JsonSerializer.Deserialize(
            """{"brokerId":1,"host":"h","port":9092}""", ClusteringJsonContext.Default.BrokerNode)!.Listeners);
    }

    [Fact]
    public void ABrokerThatRegistersAgainWithoutThemHasNone()
    {
        var state = new ClusterState();
        var membership = new ClusterMembershipService(
            new ClusterIdManager(new ClusteringConfig { BrokerId = 9 }, NullLogger<ClusterIdManager>.Instance), state,
            NullLogger<ClusterMembershipService>.Instance);

        membership.ApplyReplicatedRegistration(1, Guid.NewGuid(), 5, "10.0.0.1", 9092, null, 1, 10092, listeners: [External]);
        Assert.Equal([External], state.GetBroker(1)!.Listeners);

        membership.ApplyReplicatedRegistration(1, Guid.NewGuid(), 6, "10.0.0.1", 9092, null, 1, 10092);
        Assert.Empty(state.GetBroker(1)!.Listeners);
    }
}
