namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// The users of the broker, for a protocol that lets its clients sign in with SASL. Whoever keeps the users registers it:
/// a user signs in with the same password over every protocol that asks for it.
/// </summary>
public interface ISaslSignIn
{
    /// <summary>The names of the mechanisms that are on, such as <c>PLAIN</c> and <c>SCRAM-SHA-512</c>.</summary>
    IReadOnlyCollection<string> Mechanisms { get; }

    /// <summary>Begins to sign a client in; null for a mechanism that is not on.</summary>
    ISaslExchange? Begin(string mechanism);
}

/// <summary>What is said to and fro while one client signs in.</summary>
public interface ISaslExchange
{
    /// <summary>Takes the client's next message and answers it.</summary>
    SaslStep Next(ReadOnlyMemory<byte> fromClient);
}

/// <summary>The answer to a message of a client that signs in.</summary>
/// <param name="ToClient">What the client is told.</param>
/// <param name="User">The user it has signed in as; null while it has not.</param>
/// <param name="Refusal">Why it is not signed in and will not be; null otherwise.</param>
public readonly record struct SaslStep(ReadOnlyMemory<byte> ToClient, string? User = null, string? Refusal = null);
