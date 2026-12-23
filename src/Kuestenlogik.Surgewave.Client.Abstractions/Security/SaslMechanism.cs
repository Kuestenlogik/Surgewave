namespace Kuestenlogik.Surgewave.Client.Security;

/// <summary>How a client shows the broker who it is.</summary>
public enum SaslMechanism
{
    /// <summary>
    /// SASL PLAIN: username and password in clear text. Pair with TLS
    /// in production; on its own only safe inside a trusted network.
    /// </summary>
    Plain,

    /// <summary>SASL SCRAM-SHA-256 (RFC 5802): the password stays with the client. Native protocol only.</summary>
    ScramSha256,

    /// <summary>SASL SCRAM-SHA-512 (RFC 5802): the password stays with the client. Native protocol only.</summary>
    ScramSha512,

    /// <summary>SASL OAUTHBEARER: a bearer token. No client of this library signs in with it yet.</summary>
    OAuthBearer,
}
