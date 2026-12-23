namespace Kuestenlogik.Surgewave.Client.Security;

/// <summary>
/// The user a client signs in to the broker as, before its first request and on every connection it makes.
/// </summary>
public sealed record SaslOptions
{
    /// <summary>
    /// The mechanism, one of those the broker has on. The native protocol signs in with
    /// <see cref="SaslMechanism.Plain"/> and with SCRAM, the Kafka protocol with <see cref="SaslMechanism.Plain"/>.
    /// </summary>
    public required SaslMechanism Mechanism { get; init; }

    /// <summary>Username (or client id for OAUTHBEARER).</summary>
    public required string Username { get; init; }

    /// <summary>Password (or bearer token for OAUTHBEARER).</summary>
    public required string Password { get; init; }

    /// <summary>The options of a configuration with the mechanism by its name.</summary>
    /// <param name="mechanism"><c>PLAIN</c>, <c>SCRAM-SHA-256</c>, <c>SCRAM-SHA-512</c> or <c>OAUTHBEARER</c>; <c>PLAIN</c> if empty.</param>
    /// <param name="username">The user.</param>
    /// <param name="password">Its password.</param>
    /// <returns>The options; null without a user, which is a client that does not sign in.</returns>
    /// <exception cref="ArgumentException">There is no mechanism of that name.</exception>
    public static SaslOptions? From(string? mechanism, string? username, string? password)
        => string.IsNullOrEmpty(username) ? null : new SaslOptions
        {
            Mechanism = mechanism?.ToUpperInvariant() switch
            {
                null or "" or "PLAIN" => SaslMechanism.Plain,
                "SCRAM-SHA-256" => SaslMechanism.ScramSha256,
                "SCRAM-SHA-512" => SaslMechanism.ScramSha512,
                "OAUTHBEARER" => SaslMechanism.OAuthBearer,
                _ => throw new ArgumentException($"'{mechanism}' is no SASL mechanism: use PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", nameof(mechanism)),
            },
            Username = username,
            Password = password ?? "",
        };

    private bool PrintMembers(System.Text.StringBuilder builder)
    {
        // Not the password: options end up in logs.
        builder.Append(System.Globalization.CultureInfo.InvariantCulture, $"Mechanism = {Mechanism}, Username = {Username}");
        return true;
    }
}
