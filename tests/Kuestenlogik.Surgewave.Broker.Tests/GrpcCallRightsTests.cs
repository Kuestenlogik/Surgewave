using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>What each call of the gRPC API takes (#66).</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class GrpcCallRightsTests
{
    [Theory]
    [InlineData("TopicService", "ListTopics", null)]
    [InlineData("ConsumerService", "Fetch", null)] // a POST in its REST form
    [InlineData("SchemaRegistryService", "CheckCompatibility", null)]
    [InlineData("TopicService", "CreateTopic", "surgewave-topics")]
    [InlineData("TopicService", "AlterConfig", "surgewave-topics")]
    [InlineData("ConsumerGroupService", "DeleteGroup", "surgewave-topics")]
    [InlineData("ConsumerGroupService", "JoinGroup", "surgewave-clients")]
    [InlineData("ConsumerService", "Commit", "surgewave-clients")]
    [InlineData("TransactionService", "EndTxn", "surgewave-clients")]
    [InlineData("ProducerService", "ProduceStream", "surgewave-clients,surgewave-topics")]
    [InlineData("SecurityService", "CreateAcls", "surgewave-acl")]
    [InlineData("QuotaService", "SetQuotaConfig", "surgewave-quotas")]
    [InlineData("SchemaRegistryService", "RegisterSchema", "surgewave-schemas")]
    [InlineData("ConnectService", "PauseConnector", "surgewave-connectors")]
    [InlineData("AdminService", "AlterBrokerConfig", "")]
    [InlineData("ClusterService", "AddRaftVoter", "")]
    public void ACallTakesTheRoleOfItsArea(string service, string name, string? roles)
    {
        var call = GrpcApi.Calls.Single(call => call.Service.Name == service && call.Name == name);
        var rights = GrpcCallRights.OfPath($"/{call.Service.FullName}/{call.Name}");

        Assert.NotNull(rights);
        Assert.Equal(roles is not null, rights.Changes);
        Assert.Equal(roles ?? "", string.Join(',', rights.Roles));
    }

    [Fact]
    public void OnlyBrokersAndTheClusterAreForTheAdministratorAlone()
    {
        var alone = GrpcApi.Calls
            .Where(call => GrpcCallRights.Of(call) is { Changes: true, Roles: [] })
            .Select(call => call.Service.Name).Distinct();

        Assert.Equal(["AdminService", "ClusterService"], alone);
    }

    [Fact]
    public void ACallThatTheBrokerDoesNotHaveIsNotJudgedHere() => Assert.Null(GrpcCallRights.OfPath("/other.Service/Call"));
}
