using System.Net;

namespace Kuestenlogik.Surgewave.Pipelines.Publishing;

/// <summary>Thrown when the broker rejects a pipeline operation or cannot be reached.</summary>
public sealed class PipelinePublishException : Exception
{
    /// <summary>Creates a new <see cref="PipelinePublishException"/> with the given message.</summary>
    public PipelinePublishException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Creates a new <see cref="PipelinePublishException"/> with the given message and its cause.
    /// </summary>
    public PipelinePublishException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Creates the exception with the message and the HTTP status the server answered with.</summary>
    public PipelinePublishException(string message, HttpStatusCode statusCode)
        : base(message)
    {
        StatusCode = statusCode;
    }

    /// <summary>The HTTP status returned by the broker, when the failure was an API response.</summary>
    public HttpStatusCode? StatusCode { get; }
}
