namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// The broker did not take the client's user and password, or does not sign in with the mechanism the client uses. Trying
/// again with the same ones is of no use, so the client does not.
/// </summary>
public sealed class BrokerAuthenticationException : SurgewaveClientException
{
    /// <summary>Initializes a new instance of <see cref="BrokerAuthenticationException"/>.</summary>
    public BrokerAuthenticationException() { }

    /// <summary>Initializes a new instance of <see cref="BrokerAuthenticationException"/> with a message.</summary>
    /// <param name="message">The error message.</param>
    public BrokerAuthenticationException(string message) : base(message) { }

    /// <summary>Initializes a new instance of <see cref="BrokerAuthenticationException"/> with a message and inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The inner exception.</param>
    public BrokerAuthenticationException(string message, Exception innerException) : base(message, innerException) { }
}
