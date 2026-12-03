using System.Globalization;
using Kuestenlogik.Surgewave.Broker.Audit;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>Who asks for the quorum of the metadata log or for a change of its voters.</summary>
/// <param name="User">The authenticated user; null for a caller that is not authenticated.</param>
/// <param name="Host">The address the request came from.</param>
/// <param name="ClientId">The client id of a Kafka request; null where the protocol has none.</param>
public readonly record struct QuorumCaller(string? User, string? Host, string? ClientId = null);

/// <summary>
/// The rights to the quorum of the metadata log and the record of its changes (#347), the same for every way in:
/// Kafka's requests and the gRPC API with its REST form and the CLI.
/// </summary>
/// <remarks>
/// As Kafka has it: describing the quorum takes <c>DESCRIBE</c> on the cluster, changing its voters <c>ALTER</c>. A
/// broker without an authorizer — security is off — allows both, as it allows everything else. Every change that
/// is asked for is recorded, made or refused, where the broker has an audit log.
/// </remarks>
public sealed class QuorumAccess(IAuthorizer? authorizer, IAuditLogger? audit)
{
    /// <summary>The name of the cluster as a resource of an ACL, which is Kafka's.</summary>
    public const string ClusterResource = "kafka-cluster";

    /// <summary>The principal of a caller that is not authenticated.</summary>
    public const string Anonymous = "User:anonymous";

    /// <summary>Whether <paramref name="caller"/> may have the quorum described.</summary>
    public bool MayDescribe(QuorumCaller caller) => Allows(caller, AclOperation.Describe);

    /// <summary>Whether <paramref name="caller"/> may change the voters.</summary>
    public bool MayChange(QuorumCaller caller) => Allows(caller, AclOperation.Alter);

    /// <summary>What a caller is told that may not: the right it lacks, by the names of an ACL.</summary>
    public static string Refusal(QuorumCaller caller, bool change) =>
        $"{PrincipalOf(caller)} has no {(change ? "ALTER" : "DESCRIBE")} right on the cluster.";

    /// <summary>Records a change of the voters that was asked for, with how it ended.</summary>
    /// <param name="add">True for an addition, false for a removal.</param>
    /// <param name="nodeId">The node.</param>
    /// <param name="caller">Who asked.</param>
    /// <param name="outcome">How it ended, by the name the answer has.</param>
    /// <param name="done">Whether the change was made.</param>
    /// <param name="message">The reason where it was not.</param>
    public void RecordChange(bool add, int nodeId, QuorumCaller caller, string outcome, bool done, string? message) =>
        audit?.LogClusterEvent(
            add ? AuditEventType.VoterAdded : AuditEventType.VoterRemoved,
            ClusterResource,
            PrincipalOf(caller),
            caller.Host,
            caller.ClientId,
            success: done,
            errorMessage: done ? null : message ?? outcome,
            details: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["nodeId"] = nodeId.ToString(CultureInfo.InvariantCulture),
                ["outcome"] = outcome,
            });

    private bool Allows(QuorumCaller caller, AclOperation operation) =>
        authorizer is null
        || authorizer.Authorize(PrincipalOf(caller), caller.Host ?? "*", AclResourceType.Cluster, ClusterResource, operation).IsAllowed;

    private static string PrincipalOf(QuorumCaller caller) =>
        string.IsNullOrEmpty(caller.User) ? Anonymous : $"User:{caller.User}";
}
