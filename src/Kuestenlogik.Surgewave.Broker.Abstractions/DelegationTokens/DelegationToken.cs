namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Represents a delegation token.
/// </summary>
public sealed class DelegationToken
{
    /// <summary>The id the token is presented with.</summary>
    public required string TokenId { get; init; }

    /// <summary>The secret of the token.</summary>
    public required byte[] Hmac { get; init; }

    /// <summary>The type of the principal the token stands for, usually <c>User</c>.</summary>
    public required string OwnerPrincipalType { get; init; }

    /// <summary>The name of the principal the token stands for.</summary>
    public required string OwnerPrincipalName { get; init; }

    /// <summary>The type of the principal that asked for the token.</summary>
    public required string RequesterPrincipalType { get; init; }

    /// <summary>The name of the principal that asked for the token.</summary>
    public required string RequesterPrincipalName { get; init; }

    /// <summary>When the token was issued, in milliseconds since the epoch.</summary>
    public required long IssueTimestampMs { get; init; }

    /// <summary>When the token expires unless it is renewed, in milliseconds since the epoch.</summary>
    public long ExpiryTimestampMs { get; set; }

    /// <summary>The time a renewal cannot go beyond, in milliseconds since the epoch.</summary>
    public required long MaxTimestampMs { get; init; }

    /// <summary>The principals that may renew the token besides its owner.</summary>
    public required List<TokenRenewer> Renewers { get; init; }
}
