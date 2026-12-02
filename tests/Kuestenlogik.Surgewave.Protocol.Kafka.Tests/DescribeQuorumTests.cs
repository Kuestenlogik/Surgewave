using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests;

/// <summary>
/// DescribeQuorum answers with the quorum as the leader of the metadata log knows it, in every version Kafka has
/// (#340), and names voters and observers apart (#167).
/// </summary>
/// <remarks>
/// The handler answered from the Raft node of the broker asked, which on a follower knows nothing of the others;
/// wrote versions 0 and 1 only; and was not advertised, so Kafka's admin client never sent the request. What the
/// leader knows is held by <c>RaftQuorumDescriptionTests</c>; these hold what a client is told of it.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class DescribeQuorumTests
{
    private const string MetadataTopic = "__cluster_metadata";

    // Voters 1 to 3, of which 3 has not answered; 4 receives the log without voting.
    private static readonly QuorumDescription Quorum = new(
        LeaderId: 2, LeaderEpoch: 7, HighWatermark: 41,
        Voters: [new(1, 41, 1_700_000_000_000, 1_700_000_000_001), new(2, 42, -1, 1_700_000_000_002), new(3, -1, -1, -1)],
        Observers: [new(4, 40, 1_700_000_000_003, -1)]);

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task AClientIsToldTheLeadersViewInEveryVersion(short version)
    {
        var response = OnTheWire(await DescribeAsync(Quorum, version), version);

        Assert.Equal(ErrorCode.None, response.ErrorCode);
        var partition = Assert.Single(Assert.Single(response.Topics).Partitions);
        Assert.Equal(ErrorCode.None, partition.ErrorCode);
        Assert.Equal((2, 7, 41L), (partition.LeaderId, partition.LeaderEpoch, partition.HighWatermark));
        Assert.Equal([1, 2, 3], partition.CurrentVoters.Select(v => v.ReplicaId));
        Assert.Equal([4], partition.Observers.Select(o => o.ReplicaId));
        Assert.Equal([41L, 42L, -1L], partition.CurrentVoters.Select(v => v.LogEndOffset));

        // The timestamps are version 1's, and -1 to a client of version 0.
        Assert.Equal(
            version >= 1 ? [1_700_000_000_000, -1L, -1L] : [-1L, -1L, -1L],
            partition.CurrentVoters.Select(v => v.LastFetchTimestamp));
        Assert.Equal(
            version >= 1 ? [1_700_000_000_001, 1_700_000_000_002, -1L] : [-1L, -1L, -1L],
            partition.CurrentVoters.Select(v => v.LastCaughtUpTimestamp));
    }

    [Fact]
    public async Task Version2NamesTheVotersWithTheEndpointTheLogIsReplicatedOver()
    {
        // The cluster state has a broker for voters 1 and 2; voter 3 has not registered.
        var response = OnTheWire(await DescribeAsync(Quorum, version: 2, brokers: [1, 2]), version: 2);

        Assert.Equal([1, 2, 3], response.Nodes.Select(n => n.NodeId));
        var listener = Assert.Single(response.Nodes[0].Listeners);
        Assert.Equal(("REPLICATION", "broker-1", (ushort)10001), (listener.Name, listener.Host, listener.Port));
        Assert.Empty(response.Nodes[2].Listeners);

        // No directory ids: the zero id, as Kafka reports the voters of a static quorum.
        var partition = Assert.Single(Assert.Single(response.Topics).Partitions);
        Assert.All(partition.CurrentVoters, v => Assert.Equal(Guid.Empty, v.ReplicaDirectoryId));
        Assert.Null(partition.ErrorMessage);
    }

    [Fact]
    public async Task WithoutALeaderToAskTheClientIsToldToAskAgain()
    {
        var response = OnTheWire(await DescribeAsync(quorum: null, version: 2), version: 2);

        var partition = Assert.Single(Assert.Single(response.Topics).Partitions);
        Assert.Equal(ErrorCode.NotLeaderForPartition, partition.ErrorCode);
        Assert.Equal("No leader of the metadata log answered.", partition.ErrorMessage);
        Assert.Equal(-1, partition.LeaderId);
        Assert.Empty(partition.CurrentVoters);
        Assert.Empty(response.Nodes);
    }

    [Fact]
    public async Task APartitionThatIsNotTheMetadataLogIsUnknown()
    {
        var response = OnTheWire(await DescribeAsync(Quorum, version: 2, topic: "orders"), version: 2);

        var partition = Assert.Single(Assert.Single(response.Topics).Partitions);
        Assert.Equal(ErrorCode.UnknownTopicOrPartition, partition.ErrorCode);
        Assert.Contains("orders-0", partition.ErrorMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void TheApiIsAdvertisedInTheVersionsItIsWrittenIn()
    {
        var advertised = Assert.Single(ProtocolVersions.Advertised, range => range.ApiKey == ApiKey.DescribeQuorum);

        Assert.Equal((0, 2), ((int)advertised.Min, (int)advertised.Max));
    }

    // Every version of the request has a flexible header. Read as a header without tagged fields, the body began a
    // byte early: Kafka's kafka-metadata-quorum.sh was disconnected for a request the broker could not parse.
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void TheRequestsHeaderIsReadWithItsTaggedFields(short version)
        => Assert.True(ProtocolVersions.IsFlexible(ApiKey.DescribeQuorum, version));

    // What the client reads: the response as its bytes, read back in the version it asked in.
    private static DescribeQuorumResponse OnTheWire(DescribeQuorumResponse response, short version)
    {
        using var writer = new KafkaProtocolWriter();
        response.WriteTo(writer);
        var reader = new KafkaProtocolReader(writer.ToArray());
        var correlationId = reader.ReadInt32();
        return DescribeQuorumResponse.ReadFrom(reader, version, correlationId);
    }

    private static async Task<DescribeQuorumResponse> DescribeAsync(
        QuorumDescription? quorum, short version, int[]? brokers = null, string topic = MetadataTopic)
    {
        var config = Substitute.For<IBrokerConfigView>();
        config.BrokerId.Returns(1);

        var clusterState = new ClusterState();
        foreach (var brokerId in brokers ?? [])
        {
            clusterState.AddBroker(new BrokerNode
            {
                BrokerId = brokerId, Host = $"broker-{brokerId}", Port = 9092, ReplicationPort = 10000 + brokerId,
            });
        }

        var describer = Substitute.For<IQuorumDescriber>();
        describer.DescribeQuorumAsync(Arg.Any<CancellationToken>()).Returns(quorum);

        var clusteringConfig = new Kuestenlogik.Surgewave.Clustering.ClusteringConfig
        {
            BrokerId = 1,
            RaftDataDirectory = Path.Combine(Path.GetTempPath(), "surgewave-describequorum-" + Guid.NewGuid().ToString("N")),
        };
        var persistence = new RaftPersistence(NullLogger<RaftPersistence>.Instance, clusteringConfig);
        await using var raftNode = new RaftNode(
            NullLogger<RaftNode>.Instance, clusteringConfig, persistence, new IdleTransport(), new NoOpStateMachine());

        var handler = new RaftApiHandler(config, raftNode, persistence, clusterState, NullLogger<RaftApiHandler>.Instance);
        handler.SetQuorumDescriber(describer);

        var request = new DescribeQuorumRequest
        {
            ApiKey = ApiKey.DescribeQuorum,
            ApiVersion = version,
            CorrelationId = 1,
            ClientId = "quorum-admin",
            Topics =
            [
                new DescribeQuorumRequest.TopicData
                {
                    TopicName = topic,
                    Partitions = [new DescribeQuorumRequest.PartitionData { PartitionIndex = 0 }],
                },
            ],
        };

        var context = new RequestContext
        {
            ConnectionState = new ConnectionState("127.0.0.1"),
            ClientId = "quorum-admin",
        };

        return Assert.IsType<DescribeQuorumResponse>(await handler.HandleAsync(request, context, CancellationToken.None));
    }

    // The handler answers DescribeQuorum only where the broker has a Raft node; this one is never started.
    private sealed class IdleTransport : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(false);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => throw new NotSupportedException();

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => throw new NotSupportedException();

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
            => throw new NotSupportedException();
    }

    private sealed class NoOpStateMachine : IRaftStateMachine
    {
        public void Apply(RaftLogEntry entry) { }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }
}
