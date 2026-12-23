namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Session state for SCRAM authentication handshake
/// </summary>
public sealed class ScramSession
{
    /// <summary>The name of the user.</summary>
    public string? Username { get; set; }

    /// <summary>The first message of the client, without its header.</summary>
    public string? ClientFirstBare { get; set; }

    /// <summary>The first message of the broker.</summary>
    public string? ServerFirst { get; set; }

    /// <summary>The nonce of the client followed by that of the broker.</summary>
    public string? CombinedNonce { get; set; }

    /// <summary>The key the proof of the client is checked with.</summary>
    public byte[] StoredKey { get; set; } = [];

    /// <summary>The key the broker signs its last message with.</summary>
    public byte[] ServerKey { get; set; } = [];

    /// <summary>How far the exchange has come.</summary>
    public ScramState State { get; set; } = ScramState.Initial;

    /// <summary>Whether the user does not exist. The exchange goes on so that the client cannot tell.</summary>
    public bool IsFakeUser { get; set; }
}

/// <summary>
/// SCRAM authentication state machine states
/// </summary>
public enum ScramState
{
    /// <summary>Waiting for the first message of the client.</summary>
    Initial,

    /// <summary>Waiting for the proof of the client.</summary>
    ServerFirstSent,

    /// <summary>Done, whether it succeeded or not.</summary>
    Completed
}
