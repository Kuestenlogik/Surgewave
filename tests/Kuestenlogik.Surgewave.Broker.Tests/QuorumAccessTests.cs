using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Broker.Hosting;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The rights to the quorum of the metadata log and the record of its changes (#347): describing it takes DESCRIBE on
/// the cluster and changing its voters ALTER, asked the same way for Kafka's requests and for the gRPC API; a change
/// that is asked for is in the audit log, made or refused.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class QuorumAccessTests
{
    private static readonly QuorumCaller Admin = new("admin", "10.0.0.1", "tool");
    private static readonly QuorumCaller Reader = new("reader", "10.0.0.2");
    private static readonly QuorumCaller Nobody = new(null, "10.0.0.3");

    [Fact]
    public void ABrokerWithoutAnAuthorizerAllowsBoth()
    {
        var access = new QuorumAccess(authorizer: null, audit: null);

        Assert.True(access.MayDescribe(Nobody));
        Assert.True(access.MayChange(Nobody));
    }

    [Fact]
    public void DescribingTakesDescribeAndChangingTakesAlterOnTheCluster()
    {
        var access = new QuorumAccess(Authorizer(), audit: null);

        Assert.True(access.MayChange(Admin));
        Assert.True(access.MayDescribe(Reader));
        Assert.False(access.MayChange(Reader));

        // A caller that is not authenticated is the anonymous principal, which has no right here.
        Assert.False(access.MayDescribe(Nobody));
        Assert.False(access.MayChange(Nobody));
        Assert.Equal("User:anonymous has no ALTER right on the cluster.", QuorumAccess.Refusal(Nobody, change: true));
        Assert.Equal("User:reader has no DESCRIBE right on the cluster.", QuorumAccess.Refusal(Reader, change: false));
    }

    [Fact]
    public async Task KafkasRequestsAreRefusedWithoutTheRightAndRecorded()
    {
        var audit = new RecordingAudit();
        var handler = Handler(new QuorumAccess(Authorizer(), audit));

        var added = (AddRaftVoterResponse)await handler.HandleAsync(Add(4), Context("reader"), CancellationToken.None);
        var removed = (RemoveRaftVoterResponse)await handler.HandleAsync(Remove(3), Context(user: null), CancellationToken.None);
        var updated = (UpdateRaftVoterResponse)await handler.HandleAsync(Update(3), Context("reader"), CancellationToken.None);
        var described = (DescribeQuorumResponse)await handler.HandleAsync(Describe(), Context(user: null), CancellationToken.None);

        Assert.Equal(ErrorCode.ClusterAuthorizationFailed, added.ErrorCode);
        Assert.Equal("User:reader has no ALTER right on the cluster.", added.ErrorMessage);
        Assert.Equal(ErrorCode.ClusterAuthorizationFailed, removed.ErrorCode);
        Assert.Equal(ErrorCode.ClusterAuthorizationFailed, updated.ErrorCode);
        Assert.Equal(ErrorCode.ClusterAuthorizationFailed, described.ErrorCode);
        Assert.Equal(ErrorCode.ClusterAuthorizationFailed, Assert.Single(Assert.Single(described.Topics).Partitions).ErrorCode);

        // The two changes that were asked for, refused: who asked, from where, for which node.
        Assert.Equal(2, audit.Events.Count);
        var first = audit.Events[0];
        Assert.Equal(
            (AuditEventType.VoterAdded, "User:reader", "10.0.0.9", "tool", false),
            (first.Type, first.Principal, first.Address, first.ClientId, first.Success));
        Assert.Equal("4", first.Details["nodeId"]);
        Assert.Equal("ClusterAuthorizationFailed", first.Details["outcome"]);
        Assert.Equal((AuditEventType.VoterRemoved, "User:anonymous", false), (audit.Events[1].Type, audit.Events[1].Principal, audit.Events[1].Success));
    }

    [Fact]
    public async Task AKafkaRequestWithTheRightIsHandedOnAndRecordedWithHowItEnded()
    {
        var audit = new RecordingAudit();
        var handler = Handler(new QuorumAccess(Authorizer(), audit));

        // This broker has no metadata log, which is how the change ends.
        var added = (AddRaftVoterResponse)await handler.HandleAsync(Add(4), Context("admin"), CancellationToken.None);
        var described = (DescribeQuorumResponse)await handler.HandleAsync(Describe(), Context("reader"), CancellationToken.None);

        Assert.Equal(ErrorCode.NotLeaderForPartition, added.ErrorCode);
        Assert.NotEqual(ErrorCode.ClusterAuthorizationFailed, described.ErrorCode);
        var recorded = Assert.Single(audit.Events);
        Assert.Equal((AuditEventType.VoterAdded, "User:admin", false), (recorded.Type, recorded.Principal, recorded.Success));
        Assert.Equal("NotLeader", recorded.Details["outcome"]);
        Assert.Equal("This broker has no metadata log.", recorded.Error);
    }

    [Fact]
    public async Task TheGrpcApiAsksForTheSameRightsAndRecordsTheSame()
    {
        var audit = new RecordingAudit();
        var access = new QuorumAccess(Authorizer(), audit);
        var quorum = new Quorum();
        var cluster = new ClusterState();
        var change = new VoterChangeDto(Add: false, NodeId: 3, Guid.Empty, [], TimeSpan.Zero, AwaitCommit: true);

        var refused = await QuorumApi.ChangeAsync(quorum, cluster, access, change, new QuorumCallerDto("reader", "10.0.0.2"), CancellationToken.None);
        var hidden = await QuorumApi.DescribeAsync(quorum, cluster, access, new QuorumCallerDto(null, "10.0.0.3"), CancellationToken.None);

        // Refused before the leader is asked.
        Assert.Equal(VoterChangeStatus.NotAuthorized, refused.Status);
        Assert.Equal("User:reader has no ALTER right on the cluster.", refused.Message);
        Assert.Null(hidden.Quorum);
        Assert.Equal("User:anonymous has no DESCRIBE right on the cluster.", hidden.Denied);
        Assert.Equal(0, quorum.Asked);

        var made = await QuorumApi.ChangeAsync(quorum, cluster, access, change, new QuorumCallerDto("admin", "10.0.0.1"), CancellationToken.None);
        var shown = await QuorumApi.DescribeAsync(quorum, cluster, access, new QuorumCallerDto("reader", "10.0.0.2"), CancellationToken.None);

        Assert.Equal(VoterChangeStatus.Done, made.Status);
        Assert.Null(shown.Denied);
        Assert.Equal(2, quorum.Asked);
        Assert.Equal(
            [(AuditEventType.VoterRemoved, "User:reader", false, "NotAuthorized"), (AuditEventType.VoterRemoved, "User:admin", true, "Done")],
            audit.Events.Select(e => (e.Type, e.Principal, e.Success, e.Details["outcome"])));
    }

    // ALTER on the cluster for admin, DESCRIBE for reader, and nothing for anybody else.
    private static AclAuthorizer Authorizer()
    {
        var authorizer = new AclAuthorizer();
        foreach (var (user, operation) in new[] { ("admin", AclOperation.Alter), ("admin", AclOperation.Describe), ("reader", AclOperation.Describe) })
        {
            authorizer.AddAcl(new AclEntry
            {
                Principal = $"User:{user}",
                Host = "*",
                ResourceType = AclResourceType.Cluster,
                ResourceName = QuorumAccess.ClusterResource,
                PatternType = AclPatternType.Literal,
                Operation = operation,
                Permission = AclPermission.Allow,
            });
        }

        return authorizer;
    }

    private static RaftApiHandler Handler(QuorumAccess access)
    {
        var handler = new RaftApiHandler(
            new BrokerConfig { BrokerId = 1 }, raftNode: null, raftPersistence: null, new ClusterState(), NullLogger<RaftApiHandler>.Instance);
        handler.SetQuorumAccess(access);
        return handler;
    }

    private static RequestContext Context(string? user)
    {
        var connection = new ConnectionState("10.0.0.9");
        if (user is not null)
            connection.SetAuthenticated(user, "PLAIN");
        return new RequestContext { ConnectionState = connection, ClientId = "tool" };
    }

    private static AddRaftVoterRequest Add(int node) => new()
    {
        ApiKey = ApiKey.AddRaftVoter, ApiVersion = 0, CorrelationId = 1, ClientId = "tool",
        VoterId = node,
        TimeoutMs = 5000,
        Listeners = [new AddRaftVoterRequest.ListenerInfo { Name = "REPLICATION", Host = "h", Port = 9092 }],
    };

    private static RemoveRaftVoterRequest Remove(int node) => new()
    {
        ApiKey = ApiKey.RemoveRaftVoter, ApiVersion = 0, CorrelationId = 1, ClientId = "tool", VoterId = node,
    };

    private static UpdateRaftVoterRequest Update(int node) => new()
    {
        ApiKey = ApiKey.UpdateRaftVoter, ApiVersion = 0, CorrelationId = 1, ClientId = "tool", KRaftVersionFeature = new UpdateRaftVoterRequest.KRaftVersionFeatureInfo(),
        VoterId = node,
        Listeners = [new UpdateRaftVoterRequest.ListenerInfo { Name = "REPLICATION", Host = "h", Port = 9092 }],
    };

    private static DescribeQuorumRequest Describe() => new()
    {
        ApiKey = ApiKey.DescribeQuorum, ApiVersion = 0, CorrelationId = 1, ClientId = "tool",
        Topics =
        [
            new DescribeQuorumRequest.TopicData
            {
                TopicName = "__cluster_metadata",
                Partitions = [new DescribeQuorumRequest.PartitionData { PartitionIndex = 0 }],
            },
        ],
    };

    private sealed record Recorded(
        AuditEventType Type, string? Principal, string? Address, string? ClientId, bool Success, string? Error,
        Dictionary<string, string> Details);

    private sealed class RecordingAudit : IAuditLogger
    {
        public List<Recorded> Events { get; } = [];

        public void LogClusterEvent(
            AuditEventType eventType, string resourceName, string? principal, string? clientAddress, string? clientId,
            bool success = true, string? errorMessage = null, Dictionary<string, string>? details = null)
        {
            Assert.Equal(QuorumAccess.ClusterResource, resourceName);
            Events.Add(new Recorded(eventType, principal, clientAddress, clientId, success, errorMessage, details ?? []));
        }

        public void LogTopicEvent(
            AuditEventType eventType, string topicName, string? principal, string? clientAddress, string? clientId,
            bool success = true, string? errorMessage = null, Dictionary<string, string>? details = null) =>
            Assert.Fail("A change of the voters is no topic event.");

        public void LogAclEvent(
            AuditEventType eventType, string resourceType, string resourceName, string? principal, string? clientAddress,
            bool success = true, string? errorMessage = null, Dictionary<string, string>? details = null) =>
            Assert.Fail("A change of the voters is no ACL event.");

        public void LogAuthenticationEvent(
            AuditEventType eventType, string? principal, string? clientAddress, string? mechanism, bool success = true,
            string? errorMessage = null) =>
            Assert.Fail("A change of the voters is no authentication event.");
    }

    // A leader that makes every change and describes a quorum of one, and counts how often it was asked.
    private sealed class Quorum : IQuorumDescriber
    {
        public int Asked { get; private set; }

        public RaftConfiguration? VotersOfLog => null;

        public QuorumDescription? DescribeQuorumAsLeader() => throw new NotSupportedException();

        public Task<QuorumDescription?> DescribeQuorumAsync(CancellationToken ct)
        {
            Asked++;
            return Task.FromResult<QuorumDescription?>(new QuorumDescription(1, 1, 0, [new QuorumReplica(1, 0, -1, 0)], []));
        }

        public Task<VoterChangeResult> ChangeVoterAsLeaderAsync(VoterChange change, CancellationToken ct) =>
            throw new NotSupportedException();

        public Task<VoterChangeResult> ChangeVoterAsync(VoterChange change, CancellationToken ct)
        {
            Asked++;
            return Task.FromResult(new VoterChangeResult(VoterChangeOutcome.Done, null, 1, 1));
        }
    }
}
