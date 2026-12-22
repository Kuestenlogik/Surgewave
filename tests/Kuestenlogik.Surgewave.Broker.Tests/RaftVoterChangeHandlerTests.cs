using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// AddRaftVoter (80), RemoveRaftVoter (81) and UpdateRaftVoter (82) at the handler (#341): a request is checked for
/// its shape and handed to the leader of the metadata log. A broker without a metadata log has no leader to hand it
/// to and says so with Kafka's error; what the leader does with a change is in <c>RaftVoterChangeTests</c>, and
/// Kafka's own tool against a cluster in <c>JavaClientClusterTests</c>.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftVoterChangeHandlerTests
{
    [Fact]
    public async Task AddRaftVoter_WithoutAMetadataLog_IsAnsweredNotLeader()
    {
        var handler = BuildHandler();
        var response = await handler.HandleAsync(
            new AddRaftVoterRequest
            {
                ApiKey = ApiKey.AddRaftVoter,
                ApiVersion = 0,
                CorrelationId = 7,
                ClientId = "admin",
                ClusterId = "cluster",
                TimeoutMs = 5000,
                VoterId = 99,
                VoterDirectoryId = Guid.NewGuid(),
                Listeners = [new AddRaftVoterRequest.ListenerInfo { Name = "INTERNAL", Host = "h", Port = 9092 }],
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "admin" },
            CancellationToken.None) as AddRaftVoterResponse;

        Assert.NotNull(response);
        Assert.Equal(7, response!.CorrelationId);
        Assert.Equal(ErrorCode.NotLeaderForPartition, response.ErrorCode);
        Assert.Equal("This broker has no metadata log.", response.ErrorMessage);
    }

    [Fact]
    public async Task RemoveRaftVoter_WithoutAMetadataLog_IsAnsweredNotLeader()
    {
        var handler = BuildHandler();
        var response = await handler.HandleAsync(
            new RemoveRaftVoterRequest
            {
                ApiKey = ApiKey.RemoveRaftVoter,
                ApiVersion = 0,
                CorrelationId = 11,
                ClientId = "admin",
                ClusterId = "cluster",
                VoterId = 42,
                VoterDirectoryId = Guid.NewGuid(),
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "admin" },
            CancellationToken.None) as RemoveRaftVoterResponse;

        Assert.NotNull(response);
        Assert.Equal(11, response!.CorrelationId);
        Assert.Equal(ErrorCode.NotLeaderForPartition, response.ErrorCode);
        Assert.Equal("This broker has no metadata log.", response.ErrorMessage);
    }

    [Fact]
    public async Task UpdateRaftVoter_WithoutAMetadataLog_IsAnsweredNotLeader()
    {
        var handler = BuildHandler();
        var response = await handler.HandleAsync(
            new UpdateRaftVoterRequest
            {
                ApiKey = ApiKey.UpdateRaftVoter,
                ApiVersion = 0,
                CorrelationId = 13,
                ClientId = "admin",
                ClusterId = "cluster",
                CurrentLeaderEpoch = 1,
                VoterId = 7,
                VoterDirectoryId = Guid.NewGuid(),
                Listeners = [new UpdateRaftVoterRequest.ListenerInfo { Name = "INTERNAL", Host = "h", Port = 9092 }],
                KRaftVersionFeature = new UpdateRaftVoterRequest.KRaftVersionFeatureInfo
                {
                    MinSupportedVersion = 0,
                    MaxSupportedVersion = 1,
                },
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "admin" },
            CancellationToken.None) as UpdateRaftVoterResponse;

        Assert.NotNull(response);
        Assert.Equal(13, response!.CorrelationId);
        Assert.Equal(ErrorCode.NotLeaderForPartition, response.ErrorCode);
        Assert.Null(response.CurrentLeader);
    }

    [Theory]
    [InlineData("this-cluster", null)]
    [InlineData(null, "this-cluster")] // Not configured: the id is the one in the metadata log (#245).
    [InlineData("another-cluster", "this-cluster")]
    public async Task ARequestForAnotherClusterIsRefused(string? configured, string? committed)
    {
        var handler = BuildHandler(configured, committed);
        var response = await handler.HandleAsync(
            new RemoveRaftVoterRequest
            {
                ApiKey = ApiKey.RemoveRaftVoter,
                ApiVersion = 0,
                CorrelationId = 5,
                ClientId = "admin",
                ClusterId = "another-cluster",
                VoterId = 2,
                VoterDirectoryId = Guid.Empty,
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "admin" },
            CancellationToken.None) as RemoveRaftVoterResponse;

        Assert.Equal(ErrorCode.InconsistentClusterId, response!.ErrorCode);
    }

    [Fact]
    public void TheChangesAClientMakesAreAdvertisedInKafkasVersions()
    {
        // AddRaftVoter 0-1 and RemoveRaftVoter 0, as Kafka 4.2. UpdateRaftVoter is a controller's request to the
        // leader, on Kafka's controller listener alone, and is not named to clients.
        var advertised = ProtocolVersions.Advertised.ToDictionary(v => v.ApiKey);
        Assert.Equal((0, 1), (advertised[ApiKey.AddRaftVoter].Min, advertised[ApiKey.AddRaftVoter].Max));
        Assert.Equal((0, 0), (advertised[ApiKey.RemoveRaftVoter].Min, advertised[ApiKey.RemoveRaftVoter].Max));
        Assert.DoesNotContain(ApiKey.UpdateRaftVoter, advertised.Keys);
    }

    [Fact]
    public void HandlerAdvertisesAllThreeKip853ApiKeys()
    {
        var handler = BuildHandler();
        var keys = handler.SupportedApiKeys.ToHashSet();
        Assert.Contains(ApiKey.AddRaftVoter, keys);
        Assert.Contains(ApiKey.RemoveRaftVoter, keys);
        Assert.Contains(ApiKey.UpdateRaftVoter, keys);
    }

    [Fact]
    public async Task AddRaftVoter_NegativeVoterId_RejectedWithInvalidRequest()
    {
        // A request is checked for its shape before it is handed on.
        var handler = BuildHandler();
        var resp = await handler.HandleAsync(
            new AddRaftVoterRequest
            {
                ApiKey = ApiKey.AddRaftVoter,
                ApiVersion = 0,
                CorrelationId = 1,
                ClientId = "admin",
                ClusterId = "cluster",
                TimeoutMs = 1000,
                VoterId = -1,
                VoterDirectoryId = Guid.NewGuid(),
                Listeners = [new AddRaftVoterRequest.ListenerInfo { Name = "INTERNAL", Host = "h", Port = 9092 }],
            },
            new RequestContext { ConnectionState = new ConnectionState("h"), ClientId = "admin" },
            CancellationToken.None) as AddRaftVoterResponse;

        Assert.Equal(ErrorCode.InvalidRequest, resp!.ErrorCode);
        Assert.Contains("non-negative", resp.ErrorMessage);
    }

    [Fact]
    public async Task AddRaftVoter_NoListeners_RejectedWithInvalidRequest()
    {
        var handler = BuildHandler();
        var resp = await handler.HandleAsync(
            new AddRaftVoterRequest
            {
                ApiKey = ApiKey.AddRaftVoter,
                ApiVersion = 0,
                CorrelationId = 1,
                ClientId = "admin",
                ClusterId = "cluster",
                TimeoutMs = 1000,
                VoterId = 1,
                VoterDirectoryId = Guid.NewGuid(),
                Listeners = [],
            },
            new RequestContext { ConnectionState = new ConnectionState("h"), ClientId = "admin" },
            CancellationToken.None) as AddRaftVoterResponse;

        Assert.Equal(ErrorCode.InvalidRequest, resp!.ErrorCode);
        Assert.Contains("listener", resp.ErrorMessage);
    }

    private static RaftApiHandler BuildHandler(string? clusterId = null, string? committedClusterId = null)
    {
        // No Raft node: a broker without a metadata log.
        var config = new BrokerConfig { BrokerId = 1, ClusterId = clusterId };
        var clusterState = new ClusterState();
        if (committedClusterId is not null)
            clusterState.TrySetClusterId(committedClusterId);
        return new RaftApiHandler(
            config,
            raftNode: null,
            clusterState,
            NullLogger<RaftApiHandler>.Instance);
    }
}
