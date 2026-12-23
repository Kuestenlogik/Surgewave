using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Broker.Native.Access;

/// <summary>The client of one connection of the native protocol: who it is, and what it may do.</summary>
internal sealed class NativeCaller(NativeAuthorization authorization, string host)
{
    private volatile string? _user;

    /// <summary>The address it connected from.</summary>
    public string Host { get; } = host;

    /// <summary>Who it signed in as; null for one that did not.</summary>
    public string? User
    {
        get => _user;
        set => _user = value;
    }

    /// <summary>What was said so far of a sign-in that is not over.</summary>
    public ISaslExchange? SignIn { get; set; }

    /// <summary>Its name in an ACL.</summary>
    public string Principal => User is { } user ? $"User:{user}" : QuorumAccess.Anonymous;

    public bool MaySee(string topic) => May(AclResourceType.Topic, topic, AclOperation.Describe);
    public bool MaySeeGroup(string group) => May(AclResourceType.Group, group, AclOperation.Describe);

    public bool May(AclResourceType type, string name, AclOperation operation)
        => authorization.Authorizer is not { } authorizer || authorizer.Authorize(Principal, Host, type, name, operation).IsAllowed;

    public void RequireTopic(AclOperation operation, string? topic)
        => Require(AclResourceType.Topic, topic ?? "", operation, SurgewaveErrorCode.AuthorizationFailed);

    public void RequireGroup(AclOperation operation, string? group)
        => Require(AclResourceType.Group, group ?? "", operation, SurgewaveErrorCode.GroupAuthorizationFailed);

    public void RequireTransactionalId(AclOperation operation, string? id)
        => Require(AclResourceType.TransactionalId, id ?? "", operation, SurgewaveErrorCode.AuthorizationFailed);

    public void RequireCluster(AclOperation operation)
        => Require(AclResourceType.Cluster, QuorumAccess.ClusterResource, operation, SurgewaveErrorCode.AuthorizationFailed);

    /// <summary>Topics are created with the right on the cluster, any of them, or on the topic.</summary>
    public void RequireToCreate(string? topic)
    {
        if (!May(AclResourceType.Cluster, QuorumAccess.ClusterResource, AclOperation.Create))
            RequireTopic(AclOperation.Create, topic);
    }

    private void Require(AclResourceType type, string name, AclOperation operation, SurgewaveErrorCode refusal)
    {
        if (!May(type, name, operation))
            throw new NativeRequestRefusedException(refusal, $"{Principal} has no {operation} right on {type} '{name}'");
    }
}

/// <summary>A request the client has no right to, or that takes a sign-in first.</summary>
#pragma warning disable CA1032, CA1064 // Thrown and caught by the native protocol alone.
internal sealed class NativeRequestRefusedException(SurgewaveErrorCode code, string message) : Exception(message)
#pragma warning restore CA1032, CA1064
{
    public SurgewaveErrorCode Code { get; } = code;
}
