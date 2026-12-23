namespace Kuestenlogik.Surgewave.Setup;

/// <summary>
/// Auth mechanism the operator picked in the wizard. Maps onto the
/// <c>Surgewave:Security</c> section of the generated appsettings.json
/// — <see cref="None"/> omits the section entirely so operators on a
/// trusted LAN don't carry dead config.
/// </summary>
public enum SetupAuthMethod
{
    /// <summary>No authentication.</summary>
    None,

    /// <summary>SASL PLAIN: a user name and a password.</summary>
    SaslPlain,

    /// <summary>SASL SCRAM: a user name and a password that is never sent.</summary>
    SaslScram,

    /// <summary>TLS, with a certificate for the broker only.</summary>
    Tls,

    /// <summary>Mutual TLS: the client shows a certificate as well.</summary>
    MutualTls,
}
