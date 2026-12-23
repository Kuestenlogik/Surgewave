namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Exception thrown when a broker returns an empty or invalid response.
/// </summary>
public class BrokerResponseException : SurgewaveClientException
{
    /// <summary>
    /// The API that received the invalid response.
    /// </summary>
    public string? ApiName { get; }

    /// <summary>Creates a new <see cref="BrokerResponseException"/> with its default message.</summary>
    public BrokerResponseException() { }

    /// <summary>Creates a new <see cref="BrokerResponseException"/> with the given message.</summary>
    public BrokerResponseException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="BrokerResponseException"/> with the given message and its cause.
    /// </summary>
    public BrokerResponseException(string message, Exception innerException) : base(message, innerException) { }

    /// <summary>Creates the exception with the message and the name of the API that answered with an error.</summary>
    public BrokerResponseException(string message, string? apiName)
        : base(message)
    {
        ApiName = apiName;
    }
}
