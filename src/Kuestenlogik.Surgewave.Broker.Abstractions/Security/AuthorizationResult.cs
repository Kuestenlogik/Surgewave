namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// Result of an authorization check
/// </summary>
public readonly struct AuthorizationResult : IEquatable<AuthorizationResult>
{
    /// <summary>Whether the operation may go ahead.</summary>
    public bool IsAllowed { get; }

    /// <summary>What the decision rests on.</summary>
    public string Reason { get; }

    private AuthorizationResult(bool isAllowed, string reason)
    {
        IsAllowed = isAllowed;
        Reason = reason;
    }

    /// <summary>The operation may go ahead.</summary>
    public static AuthorizationResult Allowed(string reason) => new(true, reason);

    /// <summary>The operation is refused.</summary>
    public static AuthorizationResult Denied(string reason) => new(false, reason);

    /// <inheritdoc/>
    public bool Equals(AuthorizationResult other) =>
        IsAllowed == other.IsAllowed && Reason == other.Reason;

    /// <inheritdoc/>
    public override bool Equals(object? obj) =>
        obj is AuthorizationResult other && Equals(other);

    /// <inheritdoc/>
    public override int GetHashCode() =>
        HashCode.Combine(IsAllowed, Reason);

    /// <summary>Whether both results are the same.</summary>
    public static bool operator ==(AuthorizationResult left, AuthorizationResult right) =>
        left.Equals(right);

    /// <summary>Whether the results differ.</summary>
    public static bool operator !=(AuthorizationResult left, AuthorizationResult right) =>
        !left.Equals(right);
}
