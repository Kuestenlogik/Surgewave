using Kuestenlogik.Surgewave.Client.Security;

namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// The configuration section <c>Surgewave:SharedState</c>: roles and alerting in a topic, for several instances of
/// Control on the same brokers (#67). Without <see cref="BootstrapServers"/> each instance has its own files.
/// </summary>
public sealed class SharedStateOptions
{
    /// <summary>Section of the configuration these settings are read from.</summary>
    public const string Section = "Surgewave:SharedState";

    /// <summary>The brokers with the topic, as <c>host:port</c> separated by commas: their client port.</summary>
    public string? BootstrapServers { get; set; }

    /// <summary>The user Control signs in to these brokers as; none if empty.</summary>
    public string? SaslUsername { get; set; }

    /// <summary>The password of <see cref="SaslUsername"/>.</summary>
    public string? SaslPassword { get; set; }

    /// <summary>How to sign in: <c>PLAIN</c>, <c>SCRAM-SHA-256</c> or <c>SCRAM-SHA-512</c>, one of those the brokers have on.</summary>
    public string SaslMechanism { get; set; } = "PLAIN";

    /// <summary>The user in the form the clients take it.</summary>
    internal SaslOptions? Sasl => SaslOptions.From(SaslMechanism, SaslUsername, SaslPassword);

    /// <summary>
    /// A secret of at least 32 characters, the same for all instances. The documents are encrypted with it: who can
    /// write to the topic could make themselves an administrator otherwise, and who can read it use the addresses of
    /// the notification channels.
    /// </summary>
    public string? Key { get; set; }

    /// <summary>The topic. It is created, compacted and with one partition, if it is missing.</summary>
    public string Topic { get; set; } = "__surgewave_control";

    /// <summary>The replicas of the topic when it is created.</summary>
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>Whether the state is kept in the broker, for several instances of Control to share.</summary>
    public bool Enabled => !string.IsNullOrWhiteSpace(BootstrapServers);

    /// <exception cref="InvalidOperationException">A value is missing or not usable.</exception>
    public void Validate()
    {
        if (Key is not { Length: >= 32 })
            throw new InvalidOperationException($"{Section}:Key is a secret of at least 32 characters, the same for all instances of Control.");
        if (string.IsNullOrWhiteSpace(Topic))
            throw new InvalidOperationException($"{Section}:Topic must not be empty.");
        if (ReplicationFactor < 1)
            throw new InvalidOperationException($"{Section}:ReplicationFactor must be at least 1.");
    }
}
