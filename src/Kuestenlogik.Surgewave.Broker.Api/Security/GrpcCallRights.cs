using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Plugins;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// What the calls of the gRPC API take, over gRPC as over what is offered beside it: a call that reads takes a token, one
/// that changes something the role of its area. That the call reads, its description says (#66).
/// </summary>
public static class GrpcCallRights
{
    private static readonly Dictionary<string, RequestRights> s_byPath =
        GrpcApi.Calls.ToDictionary(call => $"/{call.Service.FullName}/{call.Name}", Of, StringComparer.Ordinal);

    /// <summary>
    /// The rights for the call of a path such as <c>/kuestenlogik.surgewave.TopicService/CreateTopic</c>, null where the
    /// broker has no such call.
    /// </summary>
    public static RequestRights? OfPath(string path) => s_byPath.GetValueOrDefault(path);

    /// <summary>The rights for <paramref name="call"/>.</summary>
    public static RequestRights Of(MethodDescriptor call) =>
        GrpcApi.OnlyReads(call) ? RequestRights.Reading : new RequestRights(true, RolesOf(call));

    private static IReadOnlyList<string> RolesOf(MethodDescriptor call) => (call.Service.Name, call.Name) switch
    {
        (nameof(TopicService), _) => [SurgewaveRoles.Topics],
        // Deleting a group is for whoever tidies up, not for its members.
        (nameof(ConsumerGroupService), nameof(ConsumerGroupService.ConsumerGroupServiceBase.DeleteGroup)) => [SurgewaveRoles.Topics],
        (nameof(ProducerService), _) => [SurgewaveRoles.Clients, SurgewaveRoles.Topics],
        (nameof(ConsumerService) or nameof(ConsumerGroupService) or nameof(TransactionService), _) => [SurgewaveRoles.Clients],
        (nameof(SecurityService), _) => [SurgewaveRoles.Acls],
        (nameof(QuotaService), _) => [SurgewaveRoles.Quotas],
        (nameof(SchemaRegistryService), _) => [SurgewaveRoles.Schemas],
        (nameof(ConnectService), _) => [SurgewaveRoles.Connectors],
        // Brokers and the cluster: the administrator alone. So is a service that is not named here.
        _ => [],
    };
}
