namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Represents a principal that can renew a delegation token.
/// </summary>
public sealed class TokenRenewer
{
    /// <summary>The type of the principal, usually <c>User</c>.</summary>
    public required string PrincipalType { get; init; }

    /// <summary>The name of the principal.</summary>
    public required string PrincipalName { get; init; }
}
