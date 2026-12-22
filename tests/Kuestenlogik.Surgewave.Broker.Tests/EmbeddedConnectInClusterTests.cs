using Kuestenlogik.Surgewave.Broker.Hosting;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// What the embedded Connect worker stores has as many replicas as the cluster's other topics, so that another broker
/// takes it over with the worker (#282); on a single broker there is one.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class EmbeddedConnectInClusterTests
{
    [Theory]
    [InlineData("1@broker-1:10092,2@broker-2:10092,3@broker-3:10092", "")]
    [InlineData("", "1@broker-1:10092,2@broker-2:10092,3@broker-3:10092")]
    [InlineData("1@broker-1:10092, 2@broker-2:10092", "1@broker-1:10092")]
    public void TheWorkerOnABrokerOfSeveral_IsOneOfSeveral(string clusterNodes, string voters)
    {
        var config = new BrokerConfig { ClusterNodes = clusterNodes, ControllerQuorumVoters = voters };
        config.Connect.Enabled = true;

        Assert.True(EmbeddedConnectInCluster.Applies(config));
    }

    [Theory]
    [InlineData("", "")]
    [InlineData("1@broker-1:10092", "1@broker-1:10092")]
    [InlineData(" , ", "")]
    public void TheWorkerOnASingleBroker_IsAlone(string clusterNodes, string voters)
    {
        var config = new BrokerConfig { ClusterNodes = clusterNodes, ControllerQuorumVoters = voters };
        config.Connect.Enabled = true;

        Assert.False(EmbeddedConnectInCluster.Applies(config));
    }

    [Fact]
    public void ABrokerOfSeveralWithoutTheWorker_IsNot()
    {
        var config = new BrokerConfig
        {
            ClusterNodes = "1@broker-1:10092,2@broker-2:10092,3@broker-3:10092",
            ControllerQuorumVoters = "1@broker-1:10092,2@broker-2:10092,3@broker-3:10092",
        };
        config.Connect.Enabled = false;

        Assert.False(EmbeddedConnectInCluster.Applies(config));
    }

    [Theory]
    [InlineData("1@broker-1:10092,2@broker-2:10092,3@broker-3:10092", null, 3)]
    [InlineData("1@broker-1:10092,2@broker-2:10092,3@broker-3:10092", 2, 2)]
    [InlineData("", null, 1)]
    [InlineData("", 2, 2)]
    public void TheStoresHaveTheReplicasOfTheCluster(string voters, int? configured, int expected)
    {
        var config = new BrokerConfig { ControllerQuorumVoters = voters, DefaultReplicationFactor = 3 };
        config.Connect.Enabled = true;
        config.Connect.InternalTopicReplicationFactor = (short?)configured;

        Assert.Equal(expected, EmbeddedConnectInCluster.StoreReplicationFactor(config));
    }
}
