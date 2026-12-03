using Google.Api;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>
/// The quorum of the metadata log and the changes of its voters as gRPC calls (#343): what the service hands to the
/// cluster, what it refuses before asking, and how the cluster's answer reads.
/// </summary>
public sealed class ClusterQuorumServiceTests
{
    private static readonly Guid Directory = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");

    [Fact]
    public async Task TheQuorumIsDescribedAsTheLeaderKnowsIt()
    {
        var service = Service(describe: (_, _) => Task.FromResult(new QuorumDescribedDto(new QuorumDto(
            LeaderId: 2,
            LeaderEpoch: 7,
            HighWatermark: 41,
            Voters:
            [
                new QuorumReplicaDto(2, Guid.Empty, 41, -1, 1000, []),
                new QuorumReplicaDto(4, Directory, 40, 900, 800, [new RaftListenerDto("REPLICATION", "node-4", 9004)]),
            ],
            Observers: [new QuorumReplicaDto(5, Guid.Empty, -1, -1, -1, [])]))));

        var answer = await service.DescribeQuorum(new DescribeQuorumRequest(), new TestServerCallContext());

        Assert.Equal(ErrorCode.None, answer.Status.ErrorCode);
        Assert.Equal((2, 7, 41L), (answer.LeaderId, answer.LeaderEpoch, answer.HighWatermark));
        Assert.Equal([2, 4], answer.Voters.Select(v => v.NodeId));
        var added = answer.Voters[1];
        Assert.Equal(Directory.ToString(), added.DirectoryId);
        Assert.Equal((40L, 900L, 800L), (added.LogEndOffset, added.LastFetchTimestamp, added.LastCaughtUpTimestamp));
        var listener = Assert.Single(added.Listeners);
        Assert.Equal(("REPLICATION", "node-4", 9004), (listener.Name, listener.Host, listener.Port));
        Assert.Equal(-1, Assert.Single(answer.Observers).LogEndOffset);
    }

    [Fact]
    public async Task WithoutALeaderTheDescriptionSaysSo()
    {
        var noLeader = await Service(describe: (_, _) => Task.FromResult(new QuorumDescribedDto(null)))
            .DescribeQuorum(new DescribeQuorumRequest(), new TestServerCallContext());
        var noLog = await Service().DescribeQuorum(new DescribeQuorumRequest(), new TestServerCallContext());

        Assert.Equal(ErrorCode.NotLeaderForPartition, noLeader.Status.ErrorCode);
        Assert.Equal("No leader of the metadata log answered.", noLeader.Status.ErrorMessage);
        Assert.Equal(-1, noLeader.LeaderId);
        Assert.Equal(ErrorCode.NotLeaderForPartition, noLog.Status.ErrorCode);
        Assert.Contains("no metadata log", noLog.Status.ErrorMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAdditionIsHandedOnAsItWasAsked()
    {
        VoterChangeDto? handed = null;
        var service = Service(change: (asked, _, _) =>
        {
            handed = asked;
            return Task.FromResult(new VoterChangeResultDto(VoterChangeStatus.Done, null, 2, 7));
        });

        var answer = await service.AddRaftVoter(
            new AddRaftVoterRequest
            {
                NodeId = 4,
                DirectoryId = Directory.ToString(),
                TimeoutMs = 5000,
                Listeners = { new RaftListener { Name = "REPLICATION", Host = "node-4", Port = 9004 } },
            },
            new TestServerCallContext());

        Assert.Equal(ErrorCode.None, answer.Status.ErrorCode);
        Assert.Equal((2, 7), (answer.LeaderId, answer.LeaderEpoch));
        Assert.NotNull(handed);
        Assert.True(handed.Add);
        Assert.Equal((4, Directory, TimeSpan.FromSeconds(5)), (handed.NodeId, handed.DirectoryId, handed.Timeout));
        Assert.Equal(new RaftListenerDto("REPLICATION", "node-4", 9004), Assert.Single(handed.Listeners));

        // The commit is waited for unless the request says otherwise.
        Assert.True(handed.AwaitCommit);
        await service.AddRaftVoter(new AddRaftVoterRequest { NodeId = 4, AckWhenCommitted = false }, new TestServerCallContext());
        Assert.False(handed.AwaitCommit);
        Assert.Empty(handed.Listeners);
        Assert.Equal(Guid.Empty, handed.DirectoryId);
    }

    [Fact]
    public async Task ARemovalIsHandedOnAsItWasAsked()
    {
        VoterChangeDto? handed = null;
        var service = Service(change: (asked, _, _) =>
        {
            handed = asked;
            return Task.FromResult(new VoterChangeResultDto(VoterChangeStatus.Done, null, 2, 7));
        });

        var answer = await service.RemoveRaftVoter(
            new RemoveRaftVoterRequest { NodeId = 3, DirectoryId = Directory.ToString() }, new TestServerCallContext());

        Assert.Equal(ErrorCode.None, answer.Status.ErrorCode);
        Assert.NotNull(handed);
        Assert.False(handed.Add);
        Assert.Equal((3, Directory, TimeSpan.Zero, true), (handed.NodeId, handed.DirectoryId, handed.Timeout, handed.AwaitCommit));
    }

    [Theory]
    [InlineData(VoterChangeStatus.NotLeader, ErrorCode.NotLeaderForPartition)]
    [InlineData(VoterChangeStatus.TimedOut, ErrorCode.RequestTimedOut)]
    [InlineData(VoterChangeStatus.DuplicateVoter, ErrorCode.DuplicateVoter)]
    [InlineData(VoterChangeStatus.VoterNotFound, ErrorCode.VoterNotFound)]
    [InlineData(VoterChangeStatus.Invalid, ErrorCode.InvalidRequest)]
    public async Task AChangeThatWasNotMadeIsAnsweredWithItsReason(VoterChangeStatus status, ErrorCode expected)
    {
        var service = Service(change: (_, _, _) => Task.FromResult(new VoterChangeResultDto(status, "why", 2, 7)));

        var answer = await service.RemoveRaftVoter(new RemoveRaftVoterRequest { NodeId = 3 }, new TestServerCallContext());

        Assert.Equal(expected, answer.Status.ErrorCode);
        Assert.Equal("why", answer.Status.ErrorMessage);
        Assert.Equal((2, 7), (answer.LeaderId, answer.LeaderEpoch));
    }

    [Fact]
    public async Task ARequestThatNamesWhatCannotBeIsRefusedBeforeTheLeaderIsAsked()
    {
        var asked = 0;
        var service = Service(change: (_, _, _) =>
        {
            asked++;
            return Task.FromResult(new VoterChangeResultDto(VoterChangeStatus.Done, null, 2, 7));
        });
        var context = new TestServerCallContext();

        var refused = new[]
        {
            await service.AddRaftVoter(new AddRaftVoterRequest { NodeId = -1 }, context),
            await service.AddRaftVoter(new AddRaftVoterRequest { NodeId = 4, DirectoryId = "no-uuid" }, context),
            await service.AddRaftVoter(new AddRaftVoterRequest { NodeId = 4, TimeoutMs = -5 }, context),
            await service.AddRaftVoter(
                new AddRaftVoterRequest { NodeId = 4, Listeners = { new RaftListener { Name = "REPLICATION", Host = "", Port = 9004 } } }, context),
            await service.AddRaftVoter(
                new AddRaftVoterRequest { NodeId = 4, Listeners = { new RaftListener { Name = "REPLICATION", Host = "node-4", Port = 70000 } } }, context),
            await service.RemoveRaftVoter(new RemoveRaftVoterRequest { NodeId = -1 }, context),
            await service.RemoveRaftVoter(new RemoveRaftVoterRequest { NodeId = 3, DirectoryId = "no-uuid" }, context),
        };

        Assert.All(refused, answer =>
        {
            Assert.Equal(ErrorCode.InvalidRequest, answer.Status.ErrorCode);
            Assert.NotEmpty(answer.Status.ErrorMessage);
            Assert.Equal(-1, answer.LeaderId);
        });
        Assert.Equal(0, asked);

        // And a broker without a metadata log makes no change.
        var none = await Service().AddRaftVoter(new AddRaftVoterRequest { NodeId = 4 }, context);
        Assert.Equal(ErrorCode.NotLeaderForPartition, none.Status.ErrorCode);
    }

    [Fact]
    public async Task ACallerWithoutTheRightIsToldSo()
    {
        // The host asks for the right (#347); the service says how it was answered, by the API's own code.
        var service = Service(
            describe: (_, _) => Task.FromResult(new QuorumDescribedDto(null, "User:a has no DESCRIBE right on the cluster.")),
            change: (_, _, _) => Task.FromResult(
                new VoterChangeResultDto(VoterChangeStatus.NotAuthorized, "User:a has no ALTER right on the cluster.", -1, -1)));

        var described = await service.DescribeQuorum(new DescribeQuorumRequest(), new TestServerCallContext());
        var changed = await service.AddRaftVoter(new AddRaftVoterRequest { NodeId = 4 }, new TestServerCallContext());

        Assert.Equal(ErrorCode.AclDenied, described.Status.ErrorCode);
        Assert.Equal("User:a has no DESCRIBE right on the cluster.", described.Status.ErrorMessage);
        Assert.Empty(described.Voters);
        Assert.Equal(ErrorCode.AclDenied, changed.Status.ErrorCode);
        Assert.Equal("User:a has no ALTER right on the cluster.", changed.Status.ErrorMessage);
    }

    [Theory]
    [InlineData("DescribeQuorum", HttpRule.PatternOneofCase.Get, "/v3/quorum")]
    [InlineData("AddRaftVoter", HttpRule.PatternOneofCase.Post, "/v3/quorum/voters")]
    [InlineData("RemoveRaftVoter", HttpRule.PatternOneofCase.Delete, "/v3/quorum/voters/{node_id}")]
    public void EachCallHasItsRestForm(string method, HttpRule.PatternOneofCase verb, string path)
    {
        var rule = ClusterService.Descriptor.FindMethodByName(method).GetOptions().GetExtension(AnnotationsExtensions.Http);

        Assert.NotNull(rule);
        Assert.Equal(verb, rule.PatternCase);
        var bound = Assert.Single(rule.AdditionalBindings);
        var paths = new[] { rule, bound }.Select(r => r.PatternCase switch
        {
            HttpRule.PatternOneofCase.Get => r.Get,
            HttpRule.PatternOneofCase.Post => r.Post,
            _ => r.Delete,
        });
        Assert.Contains(path, paths);
        Assert.Contains("/v3/clusters/{cluster_id}" + path["/v3".Length..], paths);
    }

    private static ClusterServiceImpl Service(DescribeQuorumDelegate? describe = null, ChangeVoterDelegate? change = null) => new(
        getClusterInfo: () => new ClusterInfoDto(1, "localhost", 9092, 0, 0),
        listBrokers: () => [],
        getMetadata: _ => [],
        alterReassignments: _ => [],
        listReassignments: () => [],
        triggerCompaction: _ => Task.FromResult(new CompactionResultDto(true, 0, 0, 0)),
        getCompactionStatus: _ => [],
        describeQuorum: describe,
        changeVoter: change);
}
