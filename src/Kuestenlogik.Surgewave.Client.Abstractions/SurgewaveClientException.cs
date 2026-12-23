namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Base exception for all Surgewave client errors.
/// </summary>
public class SurgewaveClientException : Exception
{
    /// <summary>Creates a new <see cref="SurgewaveClientException"/> with its default message.</summary>
    public SurgewaveClientException() { }

    /// <summary>Creates a new <see cref="SurgewaveClientException"/> with the given message.</summary>
    public SurgewaveClientException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="SurgewaveClientException"/> with the given message and its cause.
    /// </summary>
    public SurgewaveClientException(string message, Exception innerException) : base(message, innerException) { }
}
