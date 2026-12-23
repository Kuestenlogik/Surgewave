namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Represents a token owner for filtering.
/// </summary>
public sealed class TokenOwner
{
    /// <summary>The type of the principal, usually <c>User</c>.</summary>
    public required string PrincipalType { get; init; }

    /// <summary>The name of the principal.</summary>
    public required string PrincipalName { get; init; }
}
