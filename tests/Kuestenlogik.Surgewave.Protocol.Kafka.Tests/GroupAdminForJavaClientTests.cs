using Kuestenlogik.Surgewave.Coordination.Consumer;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests;

/// <summary>
/// The group admin calls as a Java 4.x admin client makes them (#195): `kafka-consumer-groups --list` lists
/// classic and KIP-848 groups in one ListGroups, and `--describe` of a classic group first asks
/// ConsumerGroupDescribe and falls back to DescribeGroups only on GROUP_ID_NOT_FOUND.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class GroupAdminForJavaClientTests
{
    private static readonly RequestContext Context = new()
    {
        ConnectionState = new ConnectionState("127.0.0.1"),
        ClientId = "adminclient-1",
    };

    [Fact]
    public async Task ListGroupsListsClassicAndConsumerGroupsWithTheirType()
    {
        var response = await ListGroups(typesFilter: []);

        Assert.Collection(response.Groups,
            g => { Assert.Equal("g-classic", g.GroupId); Assert.Equal("classic", g.GroupType); },
            g => { Assert.Equal("g-consumer", g.GroupId); Assert.Equal("consumer", g.GroupType); Assert.Equal("consumer", g.ProtocolType); });
    }

    [Fact]
    public async Task ListGroupsTypeFilterNarrowsToTheNamedTypes()
    {
        var response = await ListGroups(typesFilter: ["consumer"]);

        var group = Assert.Single(response.Groups);
        Assert.Equal("g-consumer", group.GroupId);
    }

    [Fact]
    public async Task ConsumerGroupDescribeOfAGroupItDoesNotHoldIsGroupIdNotFound()
    {
        var consumerGroups = Substitute.For<IConsumerGroupV2Coordinator>();
        consumerGroups.Describe(Arg.Any<IReadOnlyList<string>>()).Returns(
            [new ConsumerGroupDescription { GroupId = "g-classic", Status = ConsumerGroupDescribeStatus.GroupNotFound }]);
        var handler = new ConsumerGroupV2ApiHandler(consumerGroups, _ => null, NullLogger<ConsumerGroupV2ApiHandler>.Instance);

        var response = Assert.IsType<ConsumerGroupDescribeResponse>(await handler.HandleAsync(new ConsumerGroupDescribeRequest
        {
            ApiKey = ApiKey.ConsumerGroupDescribe,
            ApiVersion = 1,
            CorrelationId = 7,
            ClientId = "adminclient-1",
            GroupIds = ["g-classic"],
        }, Context, CancellationToken.None));

        var group = Assert.Single(response.Groups);
        Assert.Equal(ErrorCode.GroupIdNotFound, group.ErrorCode);
    }

    [Fact]
    public async Task ListGroupsVersion6ListsOnlyGroupsWithACommittedOffsetWhenAskedTo()
    {
        // KIP-1388: the Java admin client sends v6 when its option is set, and failed against a broker without it.
        var all = await ListGroups(typesFilter: [], version: 6);
        Assert.Equal(2, all.Groups.Count);

        var committed = await ListGroups(typesFilter: [], version: 6, requireCommittedOffsets: true);
        Assert.Equal("g-consumer", Assert.Single(committed.Groups).GroupId);
    }

    [Fact]
    public void ListGroupsVersion6ReadsItsNewField()
    {
        // StatesFilter and TypesFilter empty, RequireCommittedOffsets true, no tagged fields.
        using var reader = new BinaryReader(new MemoryStream([1, 1, 1, 0]));

        var request = ListGroupsRequest.ReadFrom(reader, apiVersion: 6, correlationId: 1, clientId: "c");

        Assert.True(request.RequireCommittedOffsets);
        Assert.Empty(request.TypesFilter);
    }

    private static async Task<ListGroupsResponse> ListGroups(List<string> typesFilter, short version = 5, bool requireCommittedOffsets = false)
    {
        var classic = Substitute.For<IConsumerGroupCoordinator>();
        classic.ListGroups(Arg.Any<IReadOnlyList<string>?>()).Returns(
            [new GroupListing("g-classic", "consumer", "Empty", "classic")]);
        classic.HasCommittedOffsets("g-consumer").Returns(true);
        var consumerGroups = Substitute.For<IConsumerGroupV2Coordinator>();
        consumerGroups.ListGroups(Arg.Any<IReadOnlyList<string>?>()).Returns(
            [new GroupListing("g-consumer", "consumer", "Stable", "consumer")]);
        var handler = new ConsumerGroupApiHandler(classic, consumerGroups, NullLogger<ConsumerGroupApiHandler>.Instance);

        return Assert.IsType<ListGroupsResponse>(await handler.HandleAsync(new ListGroupsRequest
        {
            ApiKey = ApiKey.ListGroups,
            ApiVersion = version,
            CorrelationId = 3,
            ClientId = "adminclient-1",
            TypesFilter = typesFilter,
            RequireCommittedOffsets = requireCommittedOffsets,
        }, Context, CancellationToken.None));
    }
}
